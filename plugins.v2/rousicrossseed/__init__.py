"""
Rousi Pro 辅种 · MoviePilot 插件

按 info_hash 把 MoviePilot 下载器里已完成的种子与 Rousi Pro 站方资源比对，
命中即补回站方种子一起做种，文件原地复用、不重复下载。

鉴权使用站方个人 API Key（rousi.pro「账户设置 → API Key」创建，
scope: profile:read / torrent:read / torrent:download），
只经 Authorization: Bearer 请求头传递，不落盘、不进下载 URL 或日志。
Key 优先自动读取 MP「站点管理」里识别到的 Rousi Pro 站，手填作兜底。
"""

import hashlib
import json
import os
import re
import subprocess
import time
from urllib.parse import urlencode
from datetime import datetime
from html import escape
from pathlib import Path
import threading
from threading import Event, Lock
from typing import Any, Dict, List, Optional, Tuple

import requests
from apscheduler.triggers.cron import CronTrigger
from bencode import bdecode

from app.log import logger
from app.plugins import _PluginBase
from app.schemas import NotificationType

# 段错误时把当时的线程栈打进日志（MoviePilot 直接被 SIGSEGV 杀掉时，只有内核那一行
# "segfault at 1 ... libpython3.14.so" 是没法定位的）。enable() 只是注册信号处理器，
# 不改变任何业务行为。
try:
    import faulthandler

    faulthandler.enable()
except Exception:  # 老解释器/受限环境忽略
    pass

ROUSI_BASE = "https://rousi.pro"
# 站方 PeerGo 发布种子实际用 info.source = "ROUSI" 盖章（2027-01-01 实测 id=10501/8542 的 .torrent）；
# 别站同内容种子只是 source 章不同，归一化成这个值后才能重算出站点 info_hash 命中补查
# （见 _torrent_info_hash_variants）。若站方日后给出 source_info_hash 反查，这一层会自动退居补查。
ROUSI_SOURCE_TAG = "ROUSI"
MANDATORY_TAG = "Rousi Pro辅种"   # 加进客户端的种子一律带这个标签，方便筛选/清理
# 每批哈希数：站方「一次最多 100 个」是上限而非要求。部分家用 NAS 链路对 ~4KB 的
# 长 GET URL 会超时（curl 28，而短请求正常），拆到 20 个/批把 URL 压到 <1KB 稳定连通；
# 911 颗约 46 批，仍在 55 次/分限速与站方 60 批/分上限内。
ROUSI_MATCH_BATCH = 20
# ── Rousi Pro / PeerGo 开放 API（契约见站方仓库 docs/integrations/API_V1.md）──
# 鉴权：Authorization: Bearer pgk_...（兼容 api-token 请求头）
# 取种：详情 GET /api/v1/torrents/{id} 带短时 download_url；另有站方兼容取种路由待上线
ROUSI_MATCH_API = "/api/v1/torrents/hashes"
ROUSI_STATS_API = "/api/v1/profile"                    # 获取当前用户信息（需 profile:read，连通性检测）
ROUSI_TORRENT_DETAIL_API = "/api/v1/torrents/{id}"     # 详情，含 info_hash / download_url
ROUSI_KEY_PAGE = "https://rousi.pro/"                  # 账户设置 → API Key
_HEX40 = re.compile(r"^[0-9a-f]{40}$")
# 单次请求超时从 20s 降到 12s：家用 NAS 走隧道/代理出口抖动时，卡住的请求早失败早进入
# 短退避重试，比干等 20s 更快命中正常出口；配合 3 次重试，单批最坏耗时反而比旧版短。
REQUEST_TIMEOUT = 12
# 网络抖动/429 时最多额外重试 3 次（共 4 次请求），每次都过限流器不超站方配额。
CURL_RETRIES = 3
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126 Safari/537.36"









def _cron_trigger(expr: Any, fallback: str):
    """把 5 段 cron 表达式变成「触发器对象」，永远不把字符串交给 MoviePilot。

    以前写错时会把裸字符串塞进 service["trigger"]，MP 原样交给 APScheduler 的
    add_job(func, trigger) → LookupError → 任务注册失败、任务页看不到该任务。
    现在：表达式合法就用自己的，非法/段数不对就用 fallback（两者都是硬编码合法值）。
    """
    for candidate in (str(expr or "").strip(), fallback):
        if len(candidate.split()) == 5:
            try:
                return CronTrigger.from_crontab(candidate)
            except Exception:
                continue
    return CronTrigger.from_crontab(fallback)


class _HttpResult:
    def __init__(self, status: int, content: bytes, text: str):
        self.status_code = status
        self.content = content
        self.text = text

    def json(self, default=None):
        """解析响应体；空 body / HTML 错误页 / 截断的 JSON 一律返回 default，不抛异常。

        站点被 Cloudflare 挡一下时经常回「200 + 空 body」或者一页 HTML，
        以前这里直接 json.loads，异常会一路冒到 MoviePilot，
        整轮任务就报「执行失败 Expecting value: line 1 column 1 (char 0)」。
        """
        if not (self.text or "").strip():
            return default
        try:
            return json.loads(self.text)
        except Exception as err:
            logger.warn(f"响应不是合法 JSON（{type(err).__name__}），按空处理：{self.text[:120]}")
            return default


class _RateLimiter:
    """进程内滑动窗口限流：所有下载器、所有批次共用 Rousi Pro每把 Key 的额度。"""

    def __init__(self, max_calls: int, window: float):
        self.max_calls = max(1, int(max_calls))
        self.window = float(window)
        self._calls: List[float] = []
        self._lock = Lock()

    def acquire(self) -> None:
        while True:
            with self._lock:
                now = time.time()
                cutoff = now - self.window
                self._calls = [t for t in self._calls if t > cutoff]
                if len(self._calls) < self.max_calls:
                    self._calls.append(now)
                    return
                wait = self.window - (now - self._calls[0]) + 0.01
            time.sleep(max(wait, 0.01))


# 反查与详情预留手动检测余量，取种单独限速。
_ROUSI_LIMITER = _RateLimiter(55, 60.0)
_DOWNLOAD_LIMITER = _RateLimiter(20, 60.0)


# MP 容器/宿主可能设了出网代理（如 MoviePilot 的 PROXY_HOST、标准 *_proxy 环境变量），
# 但 curl 默认不认 PROXY_HOST，导致插件一直直连、在直连被 Cloudflare 掐的链路上反复 curl 28。
# 这里只把代理用于 rousi.pro 的 curl 请求，不影响下载器与其它站点，也绝不写入配置或日志凭据。
_PROXY_ENV_KEYS = ("PROXY_HOST", "https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY", "ALL_PROXY", "all_proxy")


def _resolve_proxy(configured: str = "") -> str:
    """推导本轮生效代理：手填优先（填 direct 强制直连），否则继承 MP 的环境变量；都没有则直连。"""
    val = (configured or "").strip()
    if not val:
        for key in _PROXY_ENV_KEYS:
            ev = (os.environ.get(key) or "").strip()
            if ev:
                val = ev
                break
    if not val or val.lower() in ("direct", "none", "off", "false"):
        return ""
    # curl --proxy 需要带 scheme；裸 host:port 补 http://
    if "://" not in val:
        val = "http://" + val
    return val


def _curl_cmd(method: str, url: str, headers=None, params=None, json_body=None, data=None,
              timeout: int = REQUEST_TIMEOUT, proxy: str = "") -> Tuple[List[str], str]:
    """拼出 curl 命令（返回 cmd 和最终 URL），不发请求；并发版和单发版共用。"""
    # -L：站点常把下载地址 302 到另一台机器（M-Team 的签名地址就跳一次），requests 默认跟随，
    # curl 不加就得自己处理，漏了会拿到 0 字节。
    # --http1.1：rousi.pro 前置的 HTTP/2 偶发 "stream 1 was not closed cleanly"（curl 18，
    # 返回 HTTP 0 导致整批哈希反查被跳过）；强制 HTTP/1.1 绕开。
    # -4：rousi.pro 在 Cloudflare 上有 AAAA(IPv6) 记录，国内家庭宽带 IPv6 出口常不通，
    # curl 优先走 IPv6 会卡到超时（curl 28，20s 0 字节）；强制 IPv4 稳定连通。
    # 两者都不改请求批量与限速。
    cmd = ["curl", "-sS", "-L", "-4", "--http1.1", "--max-time", str(timeout), "-X", method]
    if proxy:
        # socks5h 让 DNS 也在代理侧解析（被墙站的域名在本地解析不到时靠它）
        cmd += ["--proxy", proxy]
    if params:
        sep = "&" if "?" in url else "?"
        url = url + sep + urlencode(params)
    if json_body is not None:
        cmd += ["-H", "Content-Type: application/json", "--data-binary", json.dumps(json_body)]
    elif data is not None:
        cmd += ["--data", urlencode(data)]
    for key, value in (headers or {}).items():
        cmd += ["-H", f"{key}: {value}"]
    cmd += ["-w", "\n%{http_code}", url]
    return cmd, url


def _curl(method: str, url: str, headers=None, params=None, json_body=None, data=None,
          timeout: int = REQUEST_TIMEOUT, proxy: str = "") -> _HttpResult:
    """用系统 curl 发请求。

    为什么不用 requests：部分 NAS/容器镜像里的 python+OpenSSL 组合会被 Cloudflare 拦（握手超时），
    而 curl 同一台机器可以正常访问；插件里对 Rousi Pro 的请求因此走 curl，其它站点仍用 requests。
    """
    cmd, url = _curl_cmd(method, url, headers=headers, params=params, json_body=json_body,
                         data=data, timeout=timeout, proxy=proxy)
    _ROUSI_LIMITER.acquire()
    result = _run_curl(cmd)
    # 429 限流与 curl 网络类失败（28 超时 / 52 空回复 / 35 TLS 握手失败 / 连接重置等）
    # 都不是致命错误，短退避重试，别让整轮辅种因为瞬时限流或代理出口抖动全军覆没。
    # 部分家用 NAS / Windows 走隧道、代理或 schannel TLS 后端时抖动极大（同一请求
    # 0.9s~20s 不等，前置空回复 curl 52，或 schannel 握手失败 curl 35），
    # 单次失败就放弃会丢掉整批哈希，重试命中率极高；重试同样过限流器，保证总频率仍在
    # 站方限额内。
    _NET_ERR_KEYS = ("timed out", "empty reply", "connection reset",
                     "connection refused", "unexpectedly closed", "prematurely",
                     "handshake", "schannel", "ssl/tls", "ssl connection")
    for attempt in range(CURL_RETRIES):
        is_429 = result.status_code == 429
        low = result.text.lower()
        is_net = result.status_code == 0 and any(k in low for k in _NET_ERR_KEYS)
        if not (is_429 or is_net):
            break
        delay = (2 * (attempt + 1)) if is_429 else (0.5 * (attempt + 1))
        is_tls = any(k in low for k in ("handshake", "schannel", "ssl/tls", "ssl connection"))
        tag = ("限流（429）" if is_429 else
               ("TLS 握手失败（curl 35）" if is_tls else
                ("空回复（curl 52）" if "empty reply" in low else "超时（curl 28）")))
        logger.warn(f"Rousi Pro {tag}，{delay}s 后重试（{attempt + 1}/{CURL_RETRIES}）")
        if delay:
            time.sleep(delay)
        _ROUSI_LIMITER.acquire()
        result = _run_curl(cmd)
    return result




def _run_curl(cmd: List[str]) -> _HttpResult:
    proc = subprocess.run(cmd, capture_output=True)
    body = proc.stdout
    status = 0
    if b"\n" in body:
        body, _, tail = body.rpartition(b"\n")
        try:
            status = int(tail.strip() or 0)
        except ValueError:
            status = 0
    text = body.decode("utf-8", "replace")
    # status=0 表示 curl 没拿到 HTTP 响应（连不上 / 超时 / TLS / 被重置），具体原因在 stderr。
    # 把它带进 text 并打一条带 URL 长度的日志，便于定位是否为长 URL 被前置代理/CDN 掐断。
    if status == 0:
        err = (proc.stderr or b"").decode("utf-8", "replace").strip()
        url_len = len(cmd[-1]) if cmd else 0
        detail = err or "curl 未返回 HTTP 状态码"
        text = f"{detail}（URL 长度 {url_len}）"
        logger.warn(f"Rousi Pro 请求网络失败：{text[:240]}")
    return _HttpResult(status, body, text)



def _verified_info(data: bytes, expected: str) -> Optional[dict]:
    """只接受与扫描结果或站点命中值一致的 v1 种子。保留 pieces 原始字节。"""
    if not data or len(data) > (17 << 20) or not _HEX40.fullmatch(expected):
        return None
    try:
        info = bdecode(data, decode=False)[b"info"]
        if isinstance(info, dict) and b"pieces" in info and hashlib.sha1(_bencode_value(info)).hexdigest() == expected:
            return info
    except Exception:
        pass
    return None










def _bencode_value(value: Any) -> bytes:
    """规范 bencode 编码（字典按字节序排序），用来算「改写 info 后」的 info_hash。"""
    if isinstance(value, bool):
        raise TypeError("bencode 没有 bool")
    if isinstance(value, int):
        return b"i%de" % value
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, (bytes, bytearray)):
        return b"%d:%s" % (len(value), bytes(value))
    if isinstance(value, (list, tuple)):
        return b"l" + b"".join(_bencode_value(v) for v in value) + b"e"
    if isinstance(value, dict):
        items = []
        for key, val in value.items():
            key = key.encode() if isinstance(key, str) else key
            items.append((key, val))
        items.sort(key=lambda kv: kv[0])
        return b"d" + b"".join(_bencode_value(k) + _bencode_value(v) for k, v in items) + b"e"
    raise TypeError(f"不支持的 bencode 类型：{type(value).__name__}")


def _torrent_info_hash_variants(data: bytes, expected: str) -> List[str]:
    """只尝试替换或移除 info.source，保留文件、分块和 private 标记。"""
    info = _verified_info(data, expected)
    if not info:
        return []
    out: List[str] = []
    for source in (ROUSI_SOURCE_TAG, None):
        clone = dict(info)
        clone.pop("source", None)
        if source is None:
            clone.pop(b"source", None)
        else:
            clone[b"source"] = source.encode()
        try:
            digest = hashlib.sha1(_bencode_value(clone)).hexdigest()
        except Exception:
            continue
        if digest not in out:
            out.append(digest)
    return out


def _content_key(files: List[Tuple[str, int]]) -> str:
    """文件清单指纹：相对路径 + 字节数，按路径排序后取 SHA1（与站点侧同一规范）。

    用途：跨站辅种按 info_hash 反查会漏 —— 每个站发布时都会把 info.source 盖成自己的章，
    同一份文件在各站的 info_hash 必然不同。文件清单指纹只看「路径 + 字节数」，
    跟谁重新打包无关，所以能跨站对上（先按内容键找候选，下载后再逐字节核对文件清单）。
    """
    items = sorted((str(path), int(size)) for path, size in files if path)
    if not items:
        return ""
    raw = "".join(f"{path}\x00{size}\n" for path, size in items)
    return hashlib.sha1(raw.encode("utf-8", "surrogateescape")).hexdigest()


class _Client:
    """下载器的最小接口：列出已完成种子、添加种子。"""

    name = ""

    def list_completed(self) -> List[Dict[str, Any]]:
        raise NotImplementedError

    def inflight(self) -> int:
        """客户端里「正在下载」的种子数（未完成）。

        用于进种限流：满了就不再往客户端塞新种，等这一批下完再补。
        不知道时返回 -1 —— 调用方据此「不限制」。
        """
        return -1

    def add(self, torrent: bytes, save_path: str, skip_check: bool, label: str = "",
            hash_hint: str = "", category: str = "", auto_tmm: bool = False) -> str:
        """添加一颗种子，返回 "ok" / "dup"（客户端里已经有了）/ "fail"。

        category / auto_tmm 是原种子的分类与自动管理状态：qB 开着「自动种子管理」时
        下载路径由分类决定，辅种必须沿用原种子的分类，否则新种子会被放到别的目录、
        校验全部失败（issue #23）。
        """
        raise NotImplementedError

    def inflight(self) -> int:
        """MP 通道：数进度没满的种子（0.10.57 之前落基类返回 -1，限流完全失效）。"""
        if self._list_all is None:
            return -1
        try:
            rows = self._list_all() or []
        except Exception:
            return -1
        n = 0
        for t in rows:
            try:
                if float(t.get("progress") or 0) < 1:
                    n += 1
            except (TypeError, ValueError):
                continue
        return n

    def delete(self, hashes: List[str], delete_files: bool = False) -> bool:
        """MP 通道删除（0.10.57 之前恒 False，下架清理一直空转）。"""
        if not self._delete or not hashes:
            return False
        ok_all = True
        for h in hashes:
            try:
                try:
                    self._delete(h, delete_files)
                except TypeError:
                    self._delete(h)
            except Exception as err:
                logger.warn(f"{self.name} 删除失败 {h[:12]}：{err}")
                ok_all = False
        return ok_all

    def inflight(self) -> int:
        """数「进度没满」的种子。之前落基类返回 -1（=不限制），进种限流对 MP 模式完全失效。"""
        if self._list_all is None:
            return -1
        try:
            rows = self._list_all() or []
        except Exception:
            return -1
        n = 0
        for t in rows:
            try:
                if float(t.get("progress") or 0) < 1:
                    n += 1
            except (TypeError, ValueError):
                continue
        return n

    def delete(self, hashes: List[str], delete_files: bool = False) -> bool:
        """删除。之前落基类恒 False —— 下架清理在 MP 模式下一直空转。"""
        if not self._delete or not hashes:
            return False
        ok_all = True
        for h in hashes:
            try:
                try:
                    self._delete(h, delete_files)
                except TypeError:
                    self._delete(h)
            except Exception as err:
                logger.warn(f"{self.name} 删除失败 {h[:12]}：{err}")
                ok_all = False
        return ok_all

    def add_tags(self, hashes: List[str], tags: List[str]) -> bool:
        """补标签。MP 各版本方法名不统一，只认构造方注入的；没有就降级 False。"""
        if not hashes or not tags or not self._tag:
            return False
        try:
            self._tag(hashes, ",".join(tags))
            return True
        except Exception as err:
            logger.warn(f"{self.name} 补标签失败：{err}")
            return False

    def recheck(self, hashes: List[str]) -> int:
        """重新校验。同上，注入才生效。"""
        if not hashes or not self._recheck:
            return 0
        try:
            self._recheck(hashes)
            return len(hashes)
        except Exception as err:
            logger.warn(f"{self.name} 重新校验失败：{err}")
            return 0

    def has(self, info_hash: str) -> bool:
        """客户端里是否已有这个 info_hash；不知道时返回 False。"""
        return False


    def export(self, info_hash: str) -> bytes:
        """导出客户端里的 .torrent 原始字节；不支持时返回空。"""
        return b""

    def files(self, info_hash: str) -> List[Dict[str, Any]]:
        """客户端里这颗种子的文件清单（相对保存路径）；不支持时返回空。"""
        return []

    def tagged_missing(self, tag: str) -> List[str]:
        """返回带该标签、但文件缺失（missingFiles）的种子 hash，用于自愈清理。"""
        return []

    def delete(self, hashes: List[str], delete_files: bool = False) -> bool:
        """从客户端移除种子（默认不删文件）。"""
        return False

    def recheck(self, hashes: List[str]) -> int:
        """让客户端对这些种子「强制重新校验」，返回提交成功的条数。

        用途：「跳过校验」时代加进来的保种种子，文件其实不在磁盘上，qB 停在 missingFiles、
        进度 0、永不下载。重新校验后它会发现数据不完整，自动进入下载。
        """
        return 0

    def tags_for(self, hashes: List[str]) -> Dict[str, str]:
        """返回 {info_hash: "tag1, tag2"}；用于自愈删除前把用户/MP 打的标签记下来。"""
        return {}

    def add_tags(self, info_hash: str, tags: str) -> bool:
        """给已有种子追加标签（不会覆盖原有标签）。"""
        return False

    def close(self) -> None:
        pass






class RousiCrossSeed(_PluginBase):
    plugin_name = "Rousi Pro 辅种"
    plugin_desc = "把下载器里其它站已完成、而 Rousi Pro 上也有的种子，按 info_hash 反查后自动拉 Rousi Pro 种子补进来一起做种。"
    plugin_icon = "https://rousi.pro/favicon.ico"
    plugin_version = "1.1.3"
    plugin_author = "fandongfox"
    author_url = "https://github.com/fandongfox/moviepilot-plugin-rousi"
    plugin_config_prefix = "rousicrossseed_"
    plugin_order = 21
    auth_level = 1

    _enabled = False            # MP 插件总开关：关掉后辅种不跑
    _crossseed_enabled = True   # 辅种开关
    _onlyonce = False           # 勾一次跑一轮，保存后自动复位
    _notify = True
    _cron = "0 0 * * *"   # 默认每日 00:00 跑一次
    _api_key = ""            # Rousi Pro / PeerGo 个人 API Key（pgk_...），只放在 Authorization: Bearer 请求头里
    _proxy = ""              # 手填 HTTP 代理（留空=自动继承 MP 容器 PROXY_HOST；填 direct=强制直连）
    _effective_proxy = ""    # 本轮实际生效的代理（手填或环境变量推导，仅用于 rousi.pro 请求）
    _mp_site_id = ""         # MP 站点管理里 Rousi Pro 站的 id（只存 id，apikey 每次初始化现读）
    _key_alerted = False     # 本次加载已经提醒过「Key 不能用」，不每个请求都发一条
    _skip_check = False
    _max_per_hour = 0        # 0 = 不限（老板 2026-11-01：不要全局上限）
    _add_label = ""
    _mp_target_clients: List[str] = []  # 从 MP 已配置下载器里多选的目标（只存名字）
    _target_state: Dict[str, Any] = {}   # 上一轮「目标下载器解析结果」，页面与日志共用
    _inherit_tags = True      # 辅种时继承原种子已有的标签（站点标签、已整理、订阅…）
    _extra_tags = ""          # 额外附加的标签，逗号分隔
    _fallback_skip_check = False
    _retry_failed = True
    # 限速接管：>0 才接管对应方向，0/空 = 不去动客户端原有设置
    _limit_dl_kib = 0
    _limit_up_kib = 0
    # 每客户端覆盖：每行 `客户端名或地址,下载KiB/s,上传KiB/s`（命中就覆盖全局，未命中用全局）
    _limit_lines = ""
    # 辅种不做进种数量控制，以下限速项仅保底留空
    _event = Event()
    _run_lock = Lock()          # 单轮互斥：保存触发与 cron 同时到点时只跑一轮，避免重复加种
    _key_cooldown_until = 0.0   # Key 失效后的冷却截止时间（epoch 秒）；检测成功即清除
    KEY_COOLDOWN_SEC = 3600     # 失效后 1 小时内不再发无效请求

    def init_plugin(self, config: dict = None):
        self.stop_service()
        onlyonce_requested = False
        if config is not None:
            self._enabled = bool(config.get("enabled", False))
            self._crossseed_enabled = bool(config.get("crossseed_enabled", True))
            self._onlyonce = bool(config.get("onlyonce", False))
            onlyonce_requested = self._onlyonce
            self._notify = bool(config.get("notify", True))
            self._cron = str(config.get("cron") or "0 0 * * *").strip()
            self._manual_key = str(config.get("api_key") or "").strip()
            self._api_key = self._manual_key
            self._proxy = str(config.get("proxy") or "").strip()
            self._effective_proxy = _resolve_proxy(self._proxy)
            # 脱敏：代理 URL 可能带 user:pass@，只显示 host:port
            _safe_proxy = re.sub(r"://[^/@]*@", "://***@", self._effective_proxy)
            logger.info(f"Rousi Pro 出网方式：{'代理 ' + _safe_proxy if self._effective_proxy else '直连'}")
            # 统一 str：老配置里可能存的是 int（早期下拉 value 是 int）。
            self._mp_site_id = str(config.get("mp_site_id") or "").strip()
            # 专用插件：自动识别 MP 站点管理里的 Rousi Pro 站，用户不必在插件里再选一次。
            # 老配置里手选过的 id 继续生效；留空时才自动找。
            if not self._mp_site_id:
                sid, site_name, _ = self._find_rousi_site()
                if sid:
                    self._mp_site_id = sid
                    self._rousi_site_name = site_name
                    logger.info(f"自动识别 MP 站点管理的 Rousi Pro 站：{site_name}（id={sid}）")
            # MP 站点管理里填了 Rousi Pro 站的 API Key 时优先用它：用户在站点管理里换 Key，
            # 插件下次保存/重载自动跟上，不必再来插件设置里改一遍。手填的 api_key 作兜底。
            if self._mp_site_id:
                mp_key = self._api_key_from_mp_site()
                if mp_key:
                    self._api_key = mp_key
                else:
                    logger.warn("MP 站点管理里选的 Rousi Pro 站没读到 API Key，退回插件设置里手填的 Key")
            self._key_alerted = False
            self._skip_check = bool(config.get("skip_check", False))
            self._add_label = str(config.get("add_label") or "").strip()
            # MP 下载器多选：只存名字（MP-xxx）
            self._mp_target_clients = [str(x).strip() for x in (config.get("mp_target_clients") or []) if str(x).strip()]
            # 升级提示：老版本的自定义下载器字段已忽略，行为变成「自动」，明确告知而不是静默变化。
            # 用户下次保存（新配置里不再有这些旧键）即自动清掉这条提示。
            old_client_cfg = any(str(config.get(k) or "").strip()
                                 for k in ("target_client", "clients_lines", "clients_json"))
            notice = ""
            if old_client_cfg and not self._mp_target_clients:
                notice = "旧版填的自定义下载器已不再支持，目前没勾选任何下载器；请到设置页「下载器」选一下。"
            try:
                self.save_data("upgrade_notice", notice)
            except Exception:
                pass
            self._inherit_tags = bool(config.get("inherit_tags", True))
            self._extra_tags = str(config.get("extra_tags") or "").strip()
            self._fallback_skip_check = bool(config.get("fallback_skip_check", False))
            self._retry_failed = bool(config.get("retry_failed", True))
            # 这个上限以前只写回配置、没在 init 里读回来 —— 表单改了不生效（2026-11-23 修）。
            try:
                self._max_per_hour = max(0, int(config.get("max_per_hour", 0) or 0))
            except Exception:
                self._max_per_hour = 0
            try:
                self._limit_dl_kib = max(0, min(10 ** 7, int(config.get("limit_dl_kib", 0) or 0)))
                self._limit_up_kib = max(0, min(10 ** 7, int(config.get("limit_up_kib", 0) or 0)))
            except Exception:
                self._limit_dl_kib = 0
                self._limit_up_kib = 0
            self._limit_lines = str(config.get("limit_lines") or "")
        self._event.clear()
        try:
            self._key_cooldown_until = float(self.get_data("key_cooldown_until") or 0)
        except Exception:
            self._key_cooldown_until = 0.0
        if config is not None:
            self._validate_targets_on_save()
        import threading
        if onlyonce_requested:
            # 勾一次只跑一轮，马上把开关写回关，否则每次点保存都会再触发一次。
            self._onlyonce = False
            self._persist()
            # onlyonce 无视启用总开关（get_state() or _onlyonce），
            # 关着总开关也能手动跑一轮。API Key 是唯一硬性前提——没有它脚本无权调用 Rousi Pro开放 API。
            if self._api_key:
                logger.info("Rousi Pro辅种：立即运行一次已触发（无视启用开关），3 秒后开始")
                threading.Thread(target=self._run_once, daemon=True).start()
            else:
                logger.warn("已勾「立即运行一次」，但没有 API Key，跳过本轮")
        # 保存后自动检测一次连通性（后台线程，不卡保存）；结果显示在插件页。
        # 连通性检测只是读状态、刷新报告，不是辅种动作，不该被总开关挡住——
        # 否则用户关着总开关时，老版本的旧报告会永远留在页面上刷不掉。
        if self._api_key:
            threading.Thread(target=self.run_tests, daemon=True).start()

    def _persist(self) -> None:
        # 只补 Rousi Pro 版本：旧配置里的方向 / 选站 / 自定义下载器字段一律不再写入
        #（代码里也已不读取），保存一次后这些遗留键就被覆盖清掉。
        self.update_config({
            "enabled": self._enabled,
            "crossseed_enabled": self._crossseed_enabled,
            "onlyonce": self._onlyonce,
            "notify": self._notify,
            "cron": self._cron,
            "api_key": self._manual_key,
            "proxy": self._proxy,
            "mp_site_id": self._mp_site_id,
            "skip_check": self._skip_check,
            "max_per_hour": self._max_per_hour,
            "add_label": self._add_label,
            "mp_target_clients": self._mp_target_clients,
            "inherit_tags": self._inherit_tags,
            "extra_tags": self._extra_tags,
            "fallback_skip_check": self._fallback_skip_check,
            "retry_failed": self._retry_failed,
            "limit_dl_kib": self._limit_dl_kib,
            "limit_up_kib": self._limit_up_kib,
            "limit_lines": self._limit_lines,
        })


    # ---------------- MP 站点管理：读取已配置的 API Key ----------------

    def _mp_sites(self) -> List[Any]:
        """MP 站点管理里的全部站点；读不到返回空列表（不猜、不伪造凭据）。"""
        try:
            from app.db.site_oper import SiteOper
            return list(SiteOper().list_order_by_pri() or [])
        except Exception as err:
            logger.warn(f"读取 MoviePilot 站点失败：{err}")
            return []

    @staticmethod
    def _site_api_key(site: Any) -> str:
        """站点 Key：优先索引器适配器里的 apikey，退回站点对象的 apikey 字段。"""
        domain = str(getattr(site, "domain", "") or "").strip()
        if domain:
            try:
                from app.helper.sites import SitesHelper
                indexer = SitesHelper().get_indexer(domain) or {}
                if isinstance(indexer, dict):
                    key = str(indexer.get("apikey") or "").strip()
                    if key:
                        return key
            except Exception:
                pass
        return str(getattr(site, "apikey", "") or "").strip()

    def _find_rousi_site(self) -> Tuple[str, str, str]:
        """自动识别 MP 站点管理里的 Rousi Pro 站，返回 (id, 站名, Key)。"""
        for site in self._mp_sites():
            domain = str(getattr(site, "domain", "") or "").lower()
            name = str(getattr(site, "name", "") or "")
            if "rousi" not in domain and "Rousi Pro" not in name and "rousi pro" not in name.lower():
                continue
            sid = str(getattr(site, "id", "") or "").strip()
            if sid:
                return sid, name or domain, self._site_api_key(site)
        return "", "", ""

    def _api_key_from_mp_site(self) -> str:
        """按已记录的站点 id 读 apikey：每次现读，站点管理里换 Key 自动跟上。"""
        if not self._mp_site_id:
            return ""
        for site in self._mp_sites():
            if str(getattr(site, "id", "")) == str(self._mp_site_id):
                return self._site_api_key(site)
        return ""

    # ---------------- Rousi Pro 开放 API / 匹配 / 下载 ----------------

    def _set_key_cooldown(self) -> None:
        """Key 被判无效后暂停发请求：避免每轮拿失效 Key 撞接口、刷日志、耗限额。"""
        until = time.time() + self.KEY_COOLDOWN_SEC
        self._key_cooldown_until = until
        try:
            self.save_data("key_cooldown_until", until)
        except Exception:
            pass
        logger.warn(f"Rousi Pro Key 失效，{int(self.KEY_COOLDOWN_SEC)} 秒内不再发请求；"
                    f"更新 Key 后保存配置或做一次连通性检测即可恢复")

    def _rousi_key_source(self) -> str:
        """连通性报告里说明这把 Key 从哪来，便于用户核对是不是站点管理里那把。"""
        if not self._mp_site_id:
            return "插件设置手填"
        name = str(getattr(self, "_rousi_site_name", "") or "").strip()
        return f"MP 站点管理（{name or self._mp_site_id}）"

    def _key_alert(self, text: str) -> None:
        """Key 不能用时提醒一次（每次加载插件最多一条），别让每个请求都刷一条通知。"""
        if self._key_alerted:
            return
        self._key_alerted = True
        try:
            self.post_message(mtype=NotificationType.SiteMessage, title="【Rousi Pro辅种】API Key 不能用", text=text)
        except Exception:
            pass

    @staticmethod
    def _error_code(rsp: Optional[_HttpResult]) -> str:
        """站点错误信封 {"error": {"code": ...}} 里的 code；不是这个形状就返回空串。"""
        if rsp is None:
            return ""
        body = rsp.json({}) or {}
        error = body.get("error") if isinstance(body, dict) else None
        return str(error.get("code") or "") if isinstance(error, dict) else ""

    def _rousi(self, method: str, path: str, **kwargs) -> Optional[_HttpResult]:
        """调 Rousi Pro / PeerGo 开放 API：只带 Authorization: Bearer pgk_...。

        契约见站方仓库 docs/integrations/API_V1.md：Bearer 与个人 api-token 头二选一，
        不带 Cookie / CSRF / Origin。没填 Key 或网络失败返回 None；其余交回调用方按状态码处理。
        """
        if not self._api_key:
            return None
        headers = kwargs.pop("headers", {})
        headers["Authorization"] = f"Bearer {self._api_key}"
        headers.setdefault("Accept", "application/json")
        try:
            kwargs.setdefault("proxy", getattr(self, "_effective_proxy", ""))
            rsp = _curl(method, f"{ROUSI_BASE}{path}", headers=headers, timeout=REQUEST_TIMEOUT, **kwargs)
        except Exception as err:
            logger.error(f"Rousi Pro 请求失败 {path}：{err}")
            return None
        if rsp.status_code == 401:
            logger.warn(f"Rousi Pro {path}：API Key 无效、已撤销或已过期")
            self._set_key_cooldown()
            self._key_alert(f"API Key 无效、已撤销或已过期。若用「MP 站点管理」读取，请更新该站点的 API Key 后重新保存插件；"
                            f"手填的话到 {ROUSI_KEY_PAGE}「账户设置 → API Key」新建一把勾「torrent:read」「torrent:download」的 Key 再填进插件设置。")
        elif rsp.status_code == 403:
            logger.warn(f"Rousi Pro {path}：这把 API Key 缺少需要的 scope 或账号无权限")
            self._set_key_cooldown()
            self._key_alert(f"这把 API Key 权限不足：辅种要「torrent:read」（查哈希/详情）和「torrent:download」（取种子）两项 scope。"
                            f"请到 {ROUSI_KEY_PAGE}「账户设置 → API Key」新建一把两项都勾上的 Key。")
        elif rsp.status_code not in (200, 201):
            logger.warn(f"Rousi Pro {path} 返回 {rsp.status_code}：{rsp.text[:160]}")
        return rsp

    # ── 唯一需要按站方 GitHub 反查契约微调的适配点 ────────────────────────────────
    # 站方已注册 GET /api/v1/torrents/hashes（OPTIONS allow: GET；无参 400
    # contract_validation_failed「请检查请求路径、参数和数据格式」），但参数名/返回字段
    # 契约尚未定稿。下面按「GET + hashes 参数 + 逗号分隔 40 位十六进制」实现：
    # 若站方最终契约不同，只需改 ROUSI_HASH_QUERY_PARAM 与 _normalise_match_rows 两处，
    # 其余辅种主流程（扫描/去重/加种/页面）完全不用动。
    ROUSI_HASH_QUERY_PARAM = "hashes"

    @staticmethod
    def _normalise_match_rows(body: Dict[str, Any]) -> List[Dict[str, Any]]:
        """把站方反查响应归一成插件内部行：{client_hash, id, info_hash, via}。

        兼容两种形状： {"matched":[{client_hash,id,info_hash,via}…]}；
        PeerGo 若按 {"items"/"torrents":[{id,info_hash,client_hash,source_info_hash}…]} 返回也能对上。
        """
        rows: List[Dict[str, Any]] = []
        raw = body.get("matched")
        if raw is None:
            raw = body.get("items") or body.get("torrents") or []
        if not isinstance(raw, list):
            return rows
        for item in raw:
            if not isinstance(item, dict):
                continue
            row = dict(item)
            row.setdefault("via", "source_info_hash" if row.get("source_info_hash") else "info_hash")
            # 站方可能只回 info_hash 不回 client_hash：用 info_hash 兜底，主流程按 client_hash 归档
            if not row.get("client_hash"):
                row["client_hash"] = str(row.get("info_hash") or "").lower()
            rows.append(row)
        return rows

    def _lookup(self, field: str, values: List[str]) -> List[Dict[str, Any]]:
        """按 info_hash 分批向站方反查，返回每批的响应体。

        只发 40 位十六进制：一条格式不对，站点会把整批答 400。
        """
        if field != "info_hashes":
            # content_keys 指纹依赖站方额外字段/索引（PeerGo 现无对应契约）；
            # 契约定稿前安静跳过，避免每轮拿它去撞 hashes 接口刷 400。
            return []
        clean = sorted({str(v or "").strip().lower() for v in values} - {""})
        wanted = [v for v in clean if _HEX40.match(v)]
        if len(wanted) < len(clean):
            logger.info(f"{len(clean) - len(wanted)} 个不是 40 位十六进制（如 v2 种子），不参与反查")
        bodies: List[Dict[str, Any]] = []
        for start in range(0, len(wanted), ROUSI_MATCH_BATCH):
            chunk = wanted[start:start + ROUSI_MATCH_BATCH]
            params = {self.ROUSI_HASH_QUERY_PARAM: ",".join(chunk)}
            rsp = self._rousi("GET", ROUSI_MATCH_API, params=params)
            if rsp is None:
                logger.warn("Rousi Pro 哈希反查失败（网络或未填 API Key），跳过这批")
                continue
            if rsp.status_code == 400 and self._error_code(rsp) == "contract_validation_failed":
                logger.warn("Rousi Pro /api/v1/torrents/hashes 参数契约未对齐（400 contract_validation_failed）；"
                            "请按站方 GitHub 契约调整 _lookup 的 params 与 _normalise_match_rows")
                continue
            if rsp.status_code != 200:
                logger.warn(f"Rousi Pro 哈希反查返回 {rsp.status_code}，跳过这批：{rsp.text[:160]}")
                continue
            body = rsp.json({}) or {}
            if isinstance(body, dict):
                bodies.append({"matched": self._normalise_match_rows(body)})
        return bodies

    def _match(self, hashes: List[str]) -> Tuple[Dict[str, List[Dict[str, Any]]], str]:
        """批量 match，返回 client_hash -> [匹配行]（同一 hash 可能同时命中 info_hash 与 source_info_hash）。"""
        by_hash: Dict[str, List[Dict[str, Any]]] = {}
        for body in self._lookup("info_hashes", hashes):
            for item in body.get("matched") or []:
                by_hash.setdefault(item.get("client_hash", ""), []).append(item)
        return by_hash, ""

    SOURCE_VARIANT_LIMIT = 400   # 一轮最多为多少个未命中的种子导出 .torrent 做归一化补查
    FRESH_WINDOW_DAYS = 14       # 最近 N 天新加的种子优先做归一化补查，不必等游标慢慢轮到


    def _match_content(self, keys: List[str]) -> Dict[str, List[Dict[str, Any]]]:
        """按「文件清单指纹」反查站点（站方若提供的 content_keys）。"""
        out: Dict[str, List[Dict[str, Any]]] = {}
        for body in self._lookup("content_keys", keys):
            for row in body.get("content") or []:
                key = (row.get("client_key") or "").strip().lower()
                if key:
                    out.setdefault(key, []).append(row)
        return out

    @staticmethod
    def _export_content_key(data: bytes) -> str:
        """从 .torrent 算内容键：多文件用 info.files 的相对路径，单文件用 info.name。"""
        try:
            torrent = bdecode(data)
        except Exception:
            return ""
        if not isinstance(torrent, dict):
            return ""
        info = torrent.get(b"info") if isinstance(torrent.get(b"info"), dict) else torrent.get("info")
        if not isinstance(info, dict):
            return ""

        def text(value: Any) -> str:
            return value.decode("utf-8", "surrogateescape") if isinstance(value, (bytes, bytearray)) else str(value)

        name = text(info.get(b"name") or info.get("name") or "")
        entries = info.get(b"files") or info.get("files")
        files: List[Tuple[str, int]] = []
        if isinstance(entries, list) and entries:
            for item in entries:
                if not isinstance(item, dict):
                    continue
                parts = item.get(b"path") or item.get("path") or []
                if not isinstance(parts, list):
                    continue
                path = "/".join(text(p) for p in parts)
                size = item.get(b"length") or item.get("length") or 0
                files.append((path, int(size)))
        elif name:
            size = info.get(b"length") or info.get("length") or 0
            files.append((name, int(size)))
        return _content_key(files)

    @staticmethod
    def _client_content_key(name: str, entries: List[Dict[str, Any]]) -> str:
        """从 qB 文件清单算同一个键：qB 的 name 带顶层目录，去掉它才是相对路径。"""
        files: List[Tuple[str, int]] = []
        for item in entries or []:
            path = str(item.get("name") or "")
            if not path:
                continue
            if name and path.startswith(name + "/"):
                path = path[len(name) + 1:]
            files.append((path, int(item.get("size") or 0)))
        return _content_key(files)

    @staticmethod
    def _added_ts(value: Any) -> float:
        """把下载器返回的 added_on 统一成 Unix 秒；兼容 qB 的秒级时间戳与 TR 的 ISO 字符串。"""
        if value is None or value == "":
            return 0.0
        if isinstance(value, (int, float)):
            return float(value)
        try:
            return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
        except Exception:
            try:
                return float(value)
            except Exception:
                return 0.0

    def _match_with_source_variants(self, client: "_Client", torrents: List[Dict[str, Any]],
                                    hashes: List[str],
                                    by_hash: Dict[str, List[Dict[str, Any]]]) -> Dict[str, List[Dict[str, Any]]]:
        """哈希反查没中的，再按「换掉 info.source 后」的哈希补查一遍。

        为什么需要这一步（2026-11-02 实例）：同一颗 `凡人修仙传 S01E198 2160p-UBWEB`，
        客户端是从 M-Team 下的（info.source = `[kp.m-team.cc] M-Team - TP`），Rousi Pro 站上那份
        只是把 source 盖成了自己的章 —— files/name/pieces/private 全部逐字段相同，
        但 info_hash 一个是 9270936b…、一个是 63d0bcd2…，站点按哈希反查自然匹配不到。
        归一化后算出来的哈希与 Rousi Pro的 info_hash 完全相等，命中就是真命中（文件逐字节一致）。
        """
        missing = [h for h in hashes if h not in by_hash and _HEX40.fullmatch(h)]
        if not missing:
            return by_hash
        retry = self._retry_hashes(client.name)
        first = [h for h in missing if h in retry]
        missing = [h for h in missing if h not in retry]
        quota = max(0, self.SOURCE_VARIANT_LIMIT - len(first))
        # 最近 FRESH_WINDOW_DAYS 天新加的种子优先补查：用户刚从别站下的种，
        # 不该在几千颗的库里等游标轮好几轮才轮到（2027-01-01 实例：2663 颗 / 每轮 400，
        # 刚下的织梦《舌尖3》排在轮转队列外，导致 added 一直为 0）。
        added = {str(t.get("hash") or "").lower(): self._added_ts(t.get("added_on")) for t in torrents}
        cutoff = time.time() - self.FRESH_WINDOW_DAYS * 86400
        fresh = sorted((h for h in missing if added.get(h, 0) >= cutoff),
                       key=lambda h: added.get(h, 0), reverse=True)
        fresh = fresh[:quota]
        fresh_set = set(fresh)
        stale = [h for h in missing if h not in fresh_set]
        # 剩余名额仍按游标轮转，避免老库里始终只处理开头那批。
        cursor_key = f"variant_cursor_{client.name}"
        start = int(self.get_data(cursor_key) or 0) % max(1, len(stale))
        picked = (stale[start:] + stale[:start])[:quota - len(fresh)]
        self.save_data(cursor_key, start + len(picked))
        alias: Dict[str, str] = {}
        for info_hash in first + fresh + picked:
            if self._event.is_set():
                return by_hash
            data = client.export(info_hash)
            for variant in _torrent_info_hash_variants(data, info_hash):
                if variant != info_hash and variant not in by_hash and variant not in alias:
                    alias[variant] = info_hash
        found = 0
        if alias:
            extra, _ = self._match(sorted(alias))
            for variant, rows in extra.items():
                owner = alias.get(variant)
                if not owner:
                    continue
                for row in rows:
                    if row.get("info_hash") != variant:
                        continue
                    hit = dict(row)
                    hit["client_hash"] = owner
                    # 客户端手里是「同一份文件的另一份种子」，Rousi Pro 这边才是缺的一侧
                    hit["via"] = "source_info_hash"
                    hit["matched_by"] = "source_normalized"
                    by_hash.setdefault(owner, []).append(hit)
                    found += 1
            if found:
                logger.info(f"info.source 归一化后补中 {found} 个（改 source 再按 info_hash 反查）")
        return by_hash


    def _download_rousi(self, torrent_id: int, expected: str) -> bytes:
        """取 Rousi Pro的种子（PeerGo）：GET 详情拿短时 download_url（约 5 分钟、绑定用户与 Key 版本），
        再不带任何凭据 GET 这条能力 URL 拿 .torrent 原始字节。

        站方兼容取种路由上线后，可改为直接拼该路由（同样用 Bearer 换短链），
        但绝不要把 pgk_ Key 拼进最终下载 URL 或日志。
        """
        rsp = self._rousi("GET", ROUSI_TORRENT_DETAIL_API.format(id=int(torrent_id)))
        if rsp is None or rsp.status_code != 200:
            return b""
        body = rsp.json({}) or {}
        # PeerGo 详情把 download_url 放在顶层或 data 里，两处都兜一下
        url = str(body.get("download_url") or "")
        if not url.startswith("http") and isinstance(body.get("data"), dict):
            url = str((body.get("data") or {}).get("download_url") or "")
        if not url.startswith(ROUSI_BASE + f"/api/compat/moviepilot/v1/torrents/{torrent_id}/download?"):
            logger.warn(f"Rousi Pro 种子详情缺少 download_url（种子 {torrent_id}）；"
                        f"若该种子需购买或账号无下载权限，也会出现空 download_url")
            return b""
        try:
            # 能力 URL 本身就是凭据：不带 Authorization，免得 Key 跟着短链出现在别处日志里
            _DOWNLOAD_LIMITER.acquire()
            got = _curl("GET", url, timeout=REQUEST_TIMEOUT, proxy=getattr(self, "_effective_proxy", ""))
        except Exception as err:
            logger.error(f"Rousi Pro 取种子失败（{torrent_id}）：{err}")
            return b""
        if got.status_code != 200:
            logger.warn(f"Rousi Pro 取种子返回 {got.status_code}（{torrent_id}）")
            return b""
        return got.content if _verified_info(got.content, expected) else b""



    # ---------------- 配置解析（给不写代码的人用行文本） ----------------

    @staticmethod



    @staticmethod


    # ---- 下载器名字匹配 ----

    @staticmethod
    def _client_aliases(name: str) -> List[str]:
        """一个下载器可能被用户写成的几种名字。

        MP 枚举出来的实例带 `MP-` 前缀（`MP-tr辅种`），而用户在设置里只会写
        `tr辅种`、`tr`。以前是 `c.name == wanted` 精确比，于是「辅种加到哪台」
        填什么都匹配不上，静默退回自动判断 —— 表现为「这个功能不生效」。
        """
        raw = str(name or "").strip()
        if not raw:
            return []
        out = [raw, raw.lower()]
        if raw.lower().startswith("mp-"):
            out += [raw[3:], raw[3:].lower()]
        host = raw.split("://", 1)[-1].strip("/")
        if host and host != raw:
            out += [host, host.lower()]
        # 去重但保持顺序
        seen, uniq = set(), []
        for x in out:
            if x and x not in seen:
                seen.add(x)
                uniq.append(x)
        return uniq

    @staticmethod
    def _normalise_target(raw: str) -> str:
        """用户填的名字：去空白（含全角空格）、去包裹引号。"""
        t = str(raw or "").replace("\u3000", " ").strip()
        for q in ('"', "'", "`", "\u201c", "\u201d", "\u2018", "\u2019"):
            if len(t) >= 2 and t.startswith(q) and t.endswith(q):
                t = t[1:-1].strip()
        return t

    def _resolve_target_clients(self, raw: str, clients: List["_Client"]) -> List["_Client"]:
        """把用户填的「辅种加到哪台」解析成实际客户端。

        匹配优先级：完全一致 → 忽略大小写 → 去掉 `MP-` 前缀后一致 → **唯一**包含。
        - 不做反向包含：`a in wanted` 会让短客户端名吞掉长输入，匹配到没点名的机器；
        - 不做单字符模糊：`t` 会命中一整片；
        - 多命中一律判歧义（返回空，让用户写全名）—— 猜错就把种子推到别的机器上，
          宁可这一轮不加。
        """
        wanted = self._normalise_target(raw)
        self._target_ambiguous = []
        if not wanted:
            return []
        low = wanted.lower()
        exact = [c for c in clients if c.name == wanted or c.name.lower() == low]
        if len(exact) > 1:
            # 两台下载器同名（或只差大小写）：用户写全名也无法区分，不能替他挑一台
            self._target_ambiguous = [c.name for c in exact]
            return []
        if exact:
            return exact
        alias = [c for c in clients
                 if any(a.lower() == low for a in self._client_aliases(c.name))]
        if len(alias) > 1:
            self._target_ambiguous = [c.name for c in alias]
            return []
        if alias:
            return alias
        if len(low) < 2:
            return []
        fuzzy = [c for c in clients
                 if any(low in a.lower() for a in self._client_aliases(c.name))]
        if len(fuzzy) == 1:
            return fuzzy
        if len(fuzzy) > 1:
            self._target_ambiguous = [c.name for c in fuzzy]
        return []


    # ---------------- MP 站点管理：辅种站点下拉与读取 ----------------


    def _mp_site_options(self) -> List[Dict[str, Any]]:
        """MP 站点列表（内部诊断用；设置页不再让用户选站）。value 统一 str。"""
        options: List[Dict[str, Any]] = []
        for site in self._mp_sites():
            sid = str(getattr(site, "id", "") or "").strip()
            name = str(getattr(site, "name", "") or getattr(site, "domain", "") or sid)
            if not sid or not name:
                continue
            options.append({"title": name, "value": sid})
        return options





    # ---------------- 下载器 ----------------

    @staticmethod
    def _is_seeding(state: str) -> bool:
        """这个状态算不算「正在做种」。qB 用 uploading/stalledUP/forcedUP…，TR 这里统一映射成 uploading。"""
        text = str(state or "").strip().lower()
        if not text:
            return False
        return text in ("uploading", "stalledup", "forcedup", "queuedup") or "seed" in text

    def _preferred_clients(self, scanned: List[Tuple["_Client", List[Dict[str, Any]]]]) -> Dict[str, str]:
        """同一颗种子出现在多个下载器里时，决定「归谁管」。

        典型场景（用户报的 bug）：qB 负责下载、Transmission 负责保种，两边都有同一颗；
        以前按扫描顺序只认第一个下载器，于是补种全落到 qB 上。现在优先选**正在做种**的那个，
        都没在做种才看扫描顺序。
        """
        first: Dict[str, str] = {}
        seeding: Dict[str, List[str]] = {}
        for client, torrents in scanned:
            for torrent in torrents:
                info_hash = torrent.get("hash")
                if not info_hash:
                    continue
                first.setdefault(info_hash, client.name)
                if self._is_seeding(torrent.get("state")):
                    names = seeding.setdefault(info_hash, [])
                    if client.name not in names:
                        names.append(client.name)
        preferred: Dict[str, str] = {}
        for info_hash, name in first.items():
            candidates = seeding.get(info_hash) or []
            preferred[info_hash] = candidates[0] if candidates else name
        # 「辅种加到哪台」**不在这里打补丁**：目标下载器在 `_apply_target_client`
        # 里就已经把客户端列表收窄成一台，这里的自动判断天然只在那台里挑。
        return preferred

    def _target_wants(self) -> List[str]:
        """最终目标名单 = 设置页 MP 下载器多选，逐个规范化、去重、保序。留空表示「自动」。"""
        wants: List[str] = []
        for raw in (self._mp_target_clients or []):
            name = self._normalise_target(raw)
            if name and name not in wants:
                wants.append(name)
        return wants

    def _validate_targets_on_save(self) -> None:
        """保存配置时就校验目标下载器：MP 里改名/删实例后当场提示，不等任务静默跑空。"""
        wants = self._target_wants()
        if not wants:
            return
        options = [str(o.get("value") or "") for o in self._mp_downloader_options() if o.get("value")]
        if not options:
            return   # MP 下载器接口暂时读不到时不在保存阶段下结论，交给运行时检测
        lowered = [o.lower() for o in options]
        problems: List[str] = []
        for want in wants:
            w = want.lower()
            if w in lowered or any(w in o or o in w for o in lowered):
                continue
            problems.append(f"目标下载器「{want}」不在 MP「设置 → 下载器」的已配置实例里")
        if problems:
            self._target_state = {
                "wanted": " + ".join(wants), "problems": problems, "available": options,
                "ok": False, "at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
            try:
                self.save_data("target_state", self._target_state)
            except Exception:
                pass
            logger.warn("保存配置时发现辅种目标不可用：" + "；".join(problems))

    def _resolve_targets(self, clients: List["_Client"]) -> Tuple[List["_Client"], List[str], List[str]]:
        """把最终目标名单解析成实际客户端，返回 (匹配到的, 问题描述, 歧义名字)。

        每个目标单独走 `_resolve_target_clients`（保持原有的精确→别名→唯一包含
        与歧义检测），再按名字并集；任何一个目标歧义/找不到都记下来，交给调用方
        「本轮不加」—— 绝不把种子推到没被点名的机器上。
        """
        matched: Dict[str, "_Client"] = {}
        problems: List[str] = []
        ambiguous: List[str] = []
        for name in self._target_wants():
            got = self._resolve_target_clients(name, clients)
            if getattr(self, "_target_ambiguous", None):
                ambiguous.extend(self._target_ambiguous)
                problems.append(f"`{name}` 同时匹配到多台：{', '.join(self._target_ambiguous)}")
            elif not got:
                problems.append(f"`{name}` 没匹配到任何下载器")
            else:
                for client in got:
                    matched.setdefault(client.name, client)
        return list(matched.values()), problems, ambiguous

    def _apply_target_client(self, clients: List["_Client"]) -> List["_Client"]:
        """把「辅种加到哪台」落实到客户端列表上（只支持 MP 已配置下载器多选）。

        语义是**只要点名的那几台**：留空才自动（谁在做种归谁）。以前这里只是给
        `preferred` 打补丁 —— 目标机器上没有的种子照样会被加到别的机器上，
        所以用户看到「指定了但还是往 qB 推」。名字也更宽松：`tr` 能匹配
        `MP-tr辅种`、`tr辅种`（MP 枚举出来的实例带 `MP-` 前缀）。
        解析不出来就本轮不加，绝不把种子推到没被点名的机器上。
        """
        wants = self._target_wants()
        if not wants:
            self._target_state = {}
            return clients
        matched, problems, ambiguous = self._resolve_targets(clients)
        available = [c.name for c in clients]
        stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        wanted_text = " + ".join(wants)
        if problems:
            self._target_state = {"wanted": wanted_text, "resolved": [c.name for c in matched],
                                  "available": available, "problems": problems, "ambiguous": ambiguous,
                                  "ok": False, "at": stamp}
            logger.error(f"辅种目标无法解析：{'; '.join(problems)}；当前可用："
                         f"{', '.join(available) or '（无）'}。本轮不向任何下载器加种")
            if matched:
                logger.error("（其中已解析到的目标也会一并停用，避免把种子推到没点名的机器上）")
            return []
        self._target_state = {"wanted": wanted_text, "resolved": [c.name for c in matched],
                              "available": available, "ok": True, "at": stamp}
        if [c.name for c in matched] != wants:
            logger.info(f"辅种目标 `{wanted_text}` → {', '.join(c.name for c in matched)}")
        return matched

    def _mp_clients(self) -> List[_Client]:
        """枚举 MoviePilot「设置 → 下载器」里的**每一个**实例。

        以前只取 `Qbittorrent()` / `Transmission()` 这两个默认实例，多下载器用户
        只会看到其中一台（issue #7）。MP v3 暴露了 DownloaderHelper，按名字列出
        所有已启用实例，一台一个适配器。
        """
        out: List[_Client] = []
        self._mp_enum_error = ""
        try:
            try:
                from app.application.downloader import DownloaderHelper
            except ImportError:
                from app.helper.downloader import DownloaderHelper
            services = DownloaderHelper().get_services() or {}
        except Exception as err:
            self._mp_enum_error = f"{type(err).__name__}: {err}"
            logger.warn(f"MoviePilot 多下载器接口不可用（{self._mp_enum_error}），"
                        f"只能看到默认下载器；此时「辅种加到哪台」填非默认机器的名字会解析不到")
            return []
        for name, info in services.items():
            instance = getattr(info, "instance", None)
            if instance is None:
                continue
            if not (hasattr(instance, "get_completed_torrents") and hasattr(instance, "add_torrent")):
                continue
            label = f"MP-{name}"
            out.append(_MPClient(label, instance.get_completed_torrents, instance.add_torrent,
                                 getattr(instance, "delete_torrent", None),
                                 getattr(instance, "get_torrents", None)))
            logger.info(f"MoviePilot 下载器已接入：{label}（{getattr(info, 'type', '?')}）")
        return out

    def _mp_downloader_options(self) -> List[Dict[str, str]]:
        """get_form 的下载器多选下拉：title=实例名+类型、value=MP-xxx（与 _mp_clients 的 label 一致）。"""
        options: List[Dict[str, str]] = []
        try:
            try:
                from app.application.downloader import DownloaderHelper
            except ImportError:
                from app.helper.downloader import DownloaderHelper
            services = DownloaderHelper().get_services() or {}
        except Exception as err:
            logger.warn(f"读取 MoviePilot 下载器列表失败：{err}")
            return options
        for name, info in services.items():
            label = f"MP-{name}"
            typ = str(getattr(info, "type", "") or "")
            options.append({"title": f"{label}（{typ}）" if typ else label, "value": label})
        return options

    def _clients(self) -> List[_Client]:
        """列出下载器：只用 MoviePilot 已配置的 qB/TR 实例。"""
        out: List[_Client] = []
        mp_clients = self._mp_clients()
        if mp_clients:
            out.extend(mp_clients)
        else:
            # 老版本 MP 或组合根未就绪：退回「默认那个 qB/TR」的老写法
            try:
                from app.modules.qbittorrent import Qbittorrent
                qb = Qbittorrent()
                if qb.is_inactive():
                    logger.info("MoviePilot 的 qBittorrent 未启用")
                else:
                    out.append(_MPClient("MP-QB", qb.get_completed_torrents, qb.add_torrent,
                                         getattr(qb, "delete_torrent", None),
                                         getattr(qb, "get_torrents", None)))
            except Exception as err:
                logger.warn(f"读取 MoviePilot qBittorrent 失败：{err}")
            try:
                from app.modules.transmission import Transmission
                tr = Transmission()
                if tr.is_inactive():
                    logger.info("MoviePilot 的 Transmission 未启用")
                else:
                    out.append(_MPClient("MP-TR", tr.get_completed_torrents, tr.add_torrent,
                                         getattr(tr, "delete_torrent", None)))
            except Exception as err:
                logger.warn(f"读取 MoviePilot Transmission 失败：{err}")
        return out

    def _collect_speed_limits(self, clients: List[_Client]) -> List[Dict[str, Any]]:
        """采集每台客户端**当前**的限速设置（不管插件有没有配、有没有接管）。"""
        # 站点契约的 SeedGroupClientLimit 是 additionalProperties:false、整数、1–32 条：
        # 读不到的客户端只把 readable 置 false、数值记 0（「不限速」），**不塞 error 之类的额外字段**，
        # 否则一台读不到会让整份上报 400 —— 那就成了「没上报」，而不是「照实上报没限速」。
        rows: List[Dict[str, Any]] = []
        for client in clients[:32]:
            row: Dict[str, Any] = {"client": str(client.name)[:128],
                                   "kind": "tr" if "tr" in str(client.name).lower() else "qb",
                                   "dl_kib": 0, "up_kib": 0,
                                   "dl_enabled": False, "up_enabled": False, "readable": False}
            try:
                data = client.get_speed_limits() or {}
            except Exception as err:
                logger.warn(f"读取限速失败（{client.name}）：{type(err).__name__}: {err}")
                data = {}
            if data:
                for key in ("dl_kib", "up_kib"):
                    try:
                        row[key] = max(0, int(data.get(key) or 0))
                    except Exception:
                        row[key] = 0
                for key in ("dl_enabled", "up_enabled"):
                    row[key] = bool(data.get(key))
                row["readable"] = True
            rows.append(row)
        return rows
    def _speed_limit_map(self) -> Dict[str, Tuple[int, int]]:
        """解析「每客户端限速」：每行 `客户端名或地址,下载KiB/s,上传KiB/s`。

        匹配用「包含」：写 `198.72`、`198.72.127.68:8081`、`MP-qb` 都能命中对应客户端。
        下载/上传任一 > 0 才算配置了这台。
        """
        out: Dict[str, Tuple[int, int]] = {}
        for line in (self._limit_lines or "").splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = [p.strip() for p in re.split(r"[,，]", line)]
            if len(parts) < 2 or not parts[0]:
                continue
            try:
                dl = max(0, int(float(parts[1] or 0)))
            except Exception:
                dl = 0
            up = 0
            if len(parts) >= 3:
                try:
                    up = max(0, int(float(parts[2] or 0)))
                except Exception:
                    up = 0
            if dl or up:
                out[parts[0].lower()] = (dl, up)
        return out

    def _limit_for(self, name: str, overrides: Dict[str, Tuple[int, int]]) -> Tuple[int, int, str]:
        """这台客户端该用哪组限速：命中覆盖行就用它，否则用全局默认。"""
        lowered = (name or "").lower()
        if lowered in overrides:                      # 精确匹配优先
            pair = overrides[lowered]
            return pair[0], pair[1], lowered
        for key in sorted(overrides, key=len, reverse=True):   # 再按 key 长度降序，宽 key 不会抢精确 key
            if key and key in lowered:
                pair = overrides[key]
                return pair[0], pair[1], key
        return int(self._limit_dl_kib or 0), int(self._limit_up_kib or 0), ""

    def _apply_speed_limits(self, clients: Optional[List[_Client]] = None) -> Dict[str, Any]:
        """强行接管下载/上传限速。

        语义（老板 2026-11-15 定）：**填了才接管，没填就一点不碰**。
          · 下载、上传各填一个 KiB/s；留空或 0 = 这一项完全不干预客户端原有设置；
          · 每次任务开始都会重新下发一次（幂等），所以有人在客户端里手改限速，下一轮会被改回来。
        """
        overrides = self._speed_limit_map()
        defaults = (int(self._limit_dl_kib or 0), int(self._limit_up_kib or 0))
        out: Dict[str, Any] = {"applied": 0, "failed": 0, "skipped": 0,
                               "dl_kib": defaults[0], "up_kib": defaults[1],
                               "clients": [], "skipped_all": False}
        if not overrides and defaults[0] <= 0 and defaults[1] <= 0:
            out["skipped_all"] = True
            return out
        for client in (clients if clients is not None else self._clients()):
            dl, up, hit = self._limit_for(client.name, overrides)
            row = {"client": client.name, "dl_kib": dl, "up_kib": up, "source": hit or "default"}
            if dl <= 0 and up <= 0:
                # 这台没配（全局也没配）→ 不接管它，保持客户端原样
                row["result"] = "skip"
                out["skipped"] += 1
                out["clients"].append(row)
                continue
            try:
                ok = client.set_speed_limits(dl, up)
            except Exception as err:
                logger.warn(f"设置限速失败（{client.name}）：{err}")
                ok = False
            row["result"] = "ok" if ok else "fail"
            out["applied" if ok else "failed"] += 1
            out["clients"].append(row)
        logger.info(f"限速接管：成功 {out['applied']} 台、失败 {out['failed']} 台、"
                    f"未配置跳过 {out['skipped']} 台；明细 "
                    + "；".join(f"{r['client']}={r['dl_kib'] or '-'}/{r['up_kib'] or '-'}"
                               f"({r['source']})" for r in out["clients"]))
        return out

    # ---------------- 节奏与去重 ----------------

    # 重试只保存任务标识。下一轮重新匹配、申请短链，不缓存带个人 Tracker 凭据的种子。
    PENDING_LIMIT = 40

    def _pending(self) -> List[Dict[str, Any]]:
        try:
            items = self.get_data("pending") or []
            return [x for x in items if isinstance(x, dict) and x.get("source_hash") and not x.get("data")]
        except Exception:
            return []

    def _save_pending(self, items: List[Dict[str, Any]]) -> None:
        self.save_data("pending", items[-self.PENDING_LIMIT:])

    def _retry_hashes(self, client_name: str) -> set:
        if not self._retry_failed:
            return set()
        return {item["source_hash"] for item in self._pending() if item.get("client") == client_name}

    def _queue_failure(self, client_name: str, key: str, source_hash: str) -> None:
        if not self._retry_failed:
            return
        items = self._pending()
        if any(x.get("key") == key for x in items):
            return
        items.append({"key": key, "client": client_name, "source_hash": source_hash})
        self._save_pending(items)

    def _detail(self, client: "_Client", torrent: Dict[str, Any], result: str, note: str = "") -> None:
        """本轮逐条明细：失败原因不再只躺在日志里，插件页可自查。"""
        details = getattr(self, "_run_details", None)
        if not isinstance(details, list):
            details = []
            self._run_details = details
        if len(details) >= 40:
            return
        details.append({
            "at": datetime.now().strftime("%H:%M:%S"),
            "client": str(client.name),
            "name": str(torrent.get("name") or torrent.get("save_path") or "")[:120],
            "hash": str(torrent.get("hash") or "")[:12],
            "result": result,
            "note": str(note)[:120],
        })

    def _place(self, client: _Client, data: bytes, torrent: Dict[str, Any], key: str,
               stats: Dict[str, int], bucket: str, hash_hint: str = "") -> bool:
        """把一颗种子放进客户端：成功 / 重复 / 失败降级 / 进失败队列，都在这里决定。

        交叉做种最常见的失败是「文件不完全一致」（多一个 nfo、少一条音轨）：校验态下客户端会
        校验失败并把种子停住，所以失败时按「跳过校验」再试一次（可关）。真的失败就进队列，
        下一轮先重试它们，而不是等下一次全量扫描再撞一遍。
        """
        save_path = torrent.get("save_path", "")
        # 标签：合并「原种子已有标签（可关）」+「用户额外指定」+ 原来那个分类/自定义标签，
        # qB 的 tags 字段接受逗号分隔的多个值。
        tags: List[str] = [MANDATORY_TAG]
        if self._inherit_tags:
            tags += [t.strip() for t in str(torrent.get("tags") or "").split(",")
                     if t.strip() and t.strip() != MANDATORY_TAG]
        tags += [t.strip() for t in str(self._extra_tags or "").split(",") if t.strip()]
        # 用户显式填的「辅种标签」才是标签；原种子的分类走 category 字段，不进 tags。
        if self._add_label and self._add_label != MANDATORY_TAG:
            tags.append(self._add_label)
        label = ",".join(dict.fromkeys(tags))
        category = str(torrent.get("category") or "").strip()
        auto_tmm = bool(torrent.get("auto_tmm"))
        if hash_hint and client.has(hash_hint):
            # 客户端里已经有这颗：qB 一定会回 Fails.，别浪费一次上传，直接记重复
            stats["duplicate"] = stats.get("duplicate", 0) + 1
            self._remember(key)
            self._detail(client, torrent, "重复", "客户端已有这颗")
            return True
        remembered = self._take_tags(hash_hint) if hash_hint else ""
        result = client.add(data, save_path, self._skip_check, label, hash_hint,
                            category=category, auto_tmm=auto_tmm)
        if remembered and result in ("ok", "dup"):
            # 先把种子放回去，再把删之前记下的标签补上（addTags 只追加不覆盖）
            if client.add_tags(hash_hint, remembered):
                logger.info(f"{hash_hint[:8]} 重新补种后已恢复原标签：{remembered}")
        if result == "ok":
            stats[bucket] += 1
            self._record_add()
            self._remember(key)
            self._detail(client, torrent, "已补种", "Rousi Pro 种子已加入下载器")
            return True
        if result == "dup":
            stats["duplicate"] = stats.get("duplicate", 0) + 1
            self._remember(key)
            # 重复说明客户端里本来就有这颗种子，之前记过的失败可以撤掉
            self._save_pending([x for x in self._pending() if x.get("key") != key])
            self._detail(client, torrent, "重复", "下载器回报重复种子")
            return True
        if not self._skip_check and self._fallback_skip_check:
            retry = client.add(data, save_path, True, label, hash_hint)
            if retry == "ok":
                logger.info(f"校验未通过，已按「跳过校验」重试成功：{key}")
                stats[bucket] += 1
                stats["retried"] = stats.get("retried", 0) + 1
                self._record_add()
                self._remember(key)
                self._detail(client, torrent, "降级补种", "校验失败后跳过校验重试成功")
                return True
            if retry == "dup":
                stats["duplicate"] = stats.get("duplicate", 0) + 1
                self._remember(key)
                self._detail(client, torrent, "重复", "降级重试后回报重复")
                return True
        stats["failed"] += 1
        self._detail(client, torrent, "失败", f"客户端返回 {result}；已进待重试队列")
        self._queue_failure(client.name, key, torrent["hash"])
        return False

    def _add_times(self) -> List[float]:
        times = self.get_data("add_times") or []
        cutoff = time.time() - 3600
        return [t for t in times if isinstance(t, (int, float)) and t > cutoff]

    def _budget_left(self) -> int:
        """整轮预算。max_per_hour=0 表示不限，返回一个很大的数（调用点只判断 <= 0）。"""
        if self._max_per_hour <= 0:
            return 1 << 30
        return max(0, self._max_per_hour - len(self._add_times()))




    def _record_add(self) -> None:
        """只有真正加进客户端的种子才占配额；扫描、匹配、失败都不占。"""
        times = self._add_times()
        times.append(time.time())
        self.save_data("add_times", times)

    def _done(self) -> List[str]:
        return self.get_data("done") or []

    def _remember(self, key: str) -> None:
        done = self._done()
        if key not in done:
            done.append(key)
        self.save_data("done", done[-10000:])

    def _forget(self, key: str) -> None:
        """撤销一条去重记忆：客户端里已经没有这颗种子时，必须允许再补一次。"""
        done = [k for k in self._done() if k != key]
        self.save_data("done", done)

    # 自愈删除时把种子原有的标签记下来：重新补种时原样加回去（issue #11）。
    TAG_MEMORY_LIMIT = 800

    def _tag_memory(self) -> Dict[str, str]:
        try:
            data = self.get_data("tag_memory") or {}
            return {str(k).lower(): str(v) for k, v in data.items() if k and v} if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _remember_tags(self, mapping: Dict[str, str]) -> None:
        if not mapping:
            return
        memory = self._tag_memory()
        for info_hash, tags in mapping.items():
            extra = [t.strip() for t in str(tags or "").split(",")
                     if t.strip() and t.strip() != MANDATORY_TAG]
            if not extra:
                continue
            merged = [t for t in (memory.get(str(info_hash).lower(), "").split(",") if memory.get(str(info_hash).lower()) else []) if t]
            for tag in extra:
                if tag not in merged:
                    merged.append(tag)
            memory[str(info_hash).lower()] = ",".join(merged)
        if len(memory) > self.TAG_MEMORY_LIMIT:
            keep = list(memory.items())[-self.TAG_MEMORY_LIMIT:]
            memory = dict(keep)
        self.save_data("tag_memory", memory)

    def _take_tags(self, info_hash: str) -> str:
        """取出这颗种子被删前记下的标签（取走即删，避免无限增长）。"""
        info_hash = str(info_hash or "").lower()
        if not info_hash:
            return ""
        memory = self._tag_memory()
        tags = memory.pop(info_hash, "")
        if tags:
            self.save_data("tag_memory", memory)
        return tags

    def _dead_hashes(self) -> List[str]:
        """文件确实缺失、被自愈清掉的 hash：这些不再重试，避免每小时加了又删。"""
        try:
            items = self.get_data("dead_hashes") or []
            return [str(h).lower() for h in items if h]
        except Exception:
            return []

    def _mark_dead(self, hashes: List[str]) -> None:
        dead = self._dead_hashes()
        for info_hash in hashes:
            info_hash = str(info_hash or "").lower()
            if info_hash and info_hash not in dead:
                dead.append(info_hash)
        self.save_data("dead_hashes", dead[-2000:])

    @staticmethod
    def _host_from_url(url: str) -> str:
        return (str(url or "").split("://", 1)[-1].split("/")[0]
                .split(":")[0].strip().lower())






    RSS_TTL = 600        # 索引缓存 10 分钟：站点侧普遍要求「≥2 分钟一次」，缓存远大于这个数
    RSS_ROWS = 100
    # 两次拉 RSS 的最小间隔（秒）。这是**插件强制**的硬下限，不靠调用方自觉：
    # 观众 audiences.me 明文要求「调整 RSS 请求间隔时间至少 2 分钟」，连点两次测试就会被怼回来。
    RSS_MIN_INTERVAL = 120
    # 按站点的下限（跟全局取更大值）：名单里的站一律不许比这更快
    RSS_INTERVAL_BY_HOST = {
        "audiences.me": 120,     # 观众：站点明确要求 ≥2 分钟
        "ptchdbits.co": 120,     # 彩虹岛：同样会回 "Prevent refresh and try again after 60s"
    }




















    # ---------------- 连通性检测（保存后自动跑，结果显示在插件页） ----------------

    _test_report: Dict[str, Any] = {}

    def _test_clients(self) -> List[str]:
        lines: List[str] = []
        clients = self._clients()
        wants = self._target_wants()
        target_names, problems, _ = self._resolve_targets(clients) if (wants and clients) else ([], [], [])
        # 指定了辅种目标时只连接/检测勾选的那几台：未勾选的实例可能停用或连不上
        # （如 192.168.199.75:8080 拒绝连接），去碰它只会刷「获取种子列表出错」，
        # 对辅种毫无用处。只有自动模式（wants 为空）才检测全部下载器。
        check = target_names if wants else clients
        target_set = {c.name for c in target_names} if wants else set()
        for client in check:
            mark = " ← 辅种目标" if client.name in target_set else ""
            torrents = client.list_completed()
            if torrents:
                lines.append(f"✅ {client.name}：连接成功，已完成 {len(torrents)} 个种子{mark}")
            else:
                # 能连上但列表为空，和连不上要分开说。
                lines.append(f"⚠️ {client.name}：连接成功，但没有已完成种子（或读取失败）{mark}")
        if not lines and not problems:
            lines.append("❌ 没有可用下载器：检查「下载器」每行格式与地址")
        for problem in problems:
            lines.append(f"❌ 辅种目标{problem}；可用：{', '.join(c.name for c in clients) or '（无）'}")
        return lines







    def _test_rousi(self) -> str:
        """GET /api/v1/profile：200 就说明 Key 能读（不显示站点账号名）；下载范围要到真取种时才知道。"""
        if not self._api_key:
            return f"❌ Rousi Pro：未填 API Key（在 {ROUSI_KEY_PAGE} 账户设置→API Key 创建，勾「profile:read」「torrent:read」「torrent:download」）"
        rsp = self._rousi("GET", ROUSI_STATS_API)
        if rsp is None:
            return "❌ Rousi Pro：连不上（网络/防火墙），稍后重试"
        if rsp.status_code == 200:
            # 检测通过即解除失效冷却，不必等满 1 小时
            self._key_cooldown_until = 0.0
            try:
                self.save_data("key_cooldown_until", 0)
            except Exception:
                pass
            return f"✅ Rousi Pro：API Key 可用 · Key 来源：{self._rousi_key_source()}"
        if rsp.status_code == 401:
            return (f"❌ Rousi Pro：API Key 无效或已过期；去 MP 站点管理更新 Rousi Pro 站的 Key，"
                    f"或在插件设置里重填（{ROUSI_KEY_PAGE}）")
        if rsp.status_code == 403:
            return "❌ Rousi Pro：API Key 权限不足，请新建一把勾「profile:read」「torrent:read」「torrent:download」的 Key"
        if rsp.status_code == 429:
            return "⚠️ Rousi Pro：请求太频繁（每把 Key 每分钟有额度），稍后自动恢复"
        return f"❌ Rousi Pro：HTTP {rsp.status_code}"


    # 报告格式版本：schema=3 起只检测 Rousi Pro API Key 与下载器（只补 Rousi Pro 版本）；
    # 老版本报告里带废弃字段和旧文案，
    # get_page 读到版本不符的就丢弃，免得升级后还显示旧检测结论。
    _TEST_REPORT_SCHEMA = 3

    def run_tests(self, persist: bool = True) -> Dict[str, Any]:
        report = {
            "schema": self._TEST_REPORT_SCHEMA,
            "at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "rousi": self._test_rousi(),
            "clients": self._test_clients(),
        }
        self._test_report = report
        if persist:
            self.save_data("test_report", report)
        logger.info(f"连通性检测：{report['rousi']}；{report['clients']}")
        return report

    # ---------------- 任务 ----------------

    def _run_once(self) -> None:
        """「立即运行一次」：等保存流程结束再跑一轮，避免和配置保存抢资源。"""
        time.sleep(3)
        # force=True：对应 get_state() or _onlyonce 的单次运行，
        # 手动触发无条件跑一轮，不受启用总开关/辅种开关限制。
        self.auto_seed(force=True)

    def auto_seed(self, force: bool = False):
        """辅种主流程：Key 冷却、单轮互斥，异常只记日志 + 站内通知，不报「执行失败」。"""
        if not force and time.time() < (getattr(self, "_key_cooldown_until", 0) or 0):
            logger.warn("Rousi Pro Key 处于失效冷却期，跳过本轮；更新 Key 后保存配置即可恢复")
            return
        if not self._run_lock.acquire(blocking=False):
            logger.info("上一轮辅种仍在执行，跳过本轮（避免重复加种和重复消耗 API 额度）")
            return
        try:
            try:
                self._auto_seed(force=force)
            except Exception as err:
                logger.error(f"辅种任务异常终止：{type(err).__name__}: {err}")
                try:
                    self.post_message(mtype=NotificationType.Plugin,
                                      title="【Rousi Pro辅种】本轮执行异常",
                                      text=f"{type(err).__name__}: {err}\n下一轮会重新开始，详细栈见 MoviePilot 日志。")
                except Exception:
                    pass
        finally:
            self._run_lock.release()

    def _auto_seed(self, force: bool = False):
        # 事件是类级 Event：reload/停止会把上一实例的 set 带过来，这里先清掉，
        # 否则本次任务会在第一个 torrent 就 break（表现为 matched=0、耗时 1 秒）。
        self._event.clear()
        self._run_details = []   # 本轮逐条明细，_finish 落盘供插件页查看
        # force=「立即运行一次」：无视总开关照跑（官方也是 enabled or onlyonce）。
        # 定时/周期任务 force=False，仍受开关控制。
        if not force and not (self._enabled and self._crossseed_enabled):
            return
        if not self._api_key:
            logger.warn("Rousi Pro 未填 API Key，跳过本次辅种")
            return
        clients = self._clients()
        if not clients:
            logger.warn("没有可用的下载器")
            return
        # 「辅种加到哪台」在这里落地：解析不出来就本轮不加（不回落自动，免得推到没点名的机器）
        all_clients = clients
        clients = self._apply_target_client(all_clients)
        try:
            self.save_data("target_state", self._target_state or {})
        except Exception:
            pass
        if not clients:
            # 目标名写错 = 本轮什么都不做，但**必须留痕**：否则面板「上次运行」停在上一轮，
            # 用户以为任务没跑，其实是名字没对上。
            state = self._target_state or {}
            stats = {"matched": 0, "added": 0, "skipped": 0, "failed": 0,
                     "duplicate": 0, "retried": 0, "already": 0}
            self.save_data("last_run", {
                "at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), **stats,
                "reason": (f"辅种目标 {state.get('wanted')} 匹配到多台下载器，本轮跳过"
                           if state.get("ambiguous") else
                           f"辅种目标 {state.get('wanted')} 不存在，本轮跳过")})
            return
        # 自愈：上一轮加进去但文件对不上的（state=missingFiles），清掉，别在 qB 里留垃圾
        for client in clients:
            missing = client.tagged_missing(MANDATORY_TAG)
            if missing:
                # 用户/MP 给这些种子打的标签（已整理、订阅、MEDIA-AGENT…）不是我们的，
                # 删种子会把它们一起抹掉；删之前记下来，重新补种时原样加回去（issue #11）。
                self._remember_tags(client.tags_for(missing))
                client.delete(missing)
                self._mark_dead(missing)
                logger.warn(f"{client.name}：清理 {len(missing)} 个文件缺失的辅种种（只删种子，不删文件）")
        stats = {"matched": 0, "added": 0, "skipped": 0, "failed": 0,
                 "duplicate": 0, "retried": 0, "already": 0}
        done = set(self._done())
        dead = set(self._dead_hashes())   # 文件确实缺失、已被自愈清掉的，不再重试
        # 先把所有客户端扫一遍：tracker 不允许同一账号同一颗种子在多个客户端同时做种，
        # 所以“另一边已经有的 Rousi Pro种”必须跳过，不能只在本客户端内去重。
        # 旧版本的待重试项不含可校验的来源哈希，随正常扫描重新匹配。
        if any(isinstance(item, dict) and item.get("data") for item in self.get_data("pending") or []):
            self._save_pending(self._pending())
        # 扫描范围：**指定了辅种目标**时只连接勾选的目标机，未勾选的下载器一概不碰
        # —— 它们可能停用或连不上（如 192.168.199.75:8080 拒绝连接），去读只会刷
        # 「获取种子列表出错」的 ERROR，且对辅种毫无价值。只有自动模式（未勾选，
        # wants 为空）才扫全部下载器：此时「加种落谁」由 _preferred_clients 决定，
        # 而去重用的 hash 视图必须覆盖全部机器，免得同一颗种子在多台重复拉。
        wants = self._target_wants()
        scan_clients = clients if wants else all_clients
        target_ids = {id(c) for c in clients}
        scanned = []
        all_hashes = set()
        for client in scan_clients:
            torrents = client.list_completed()
            if not torrents:
                continue
            all_hashes.update(t["hash"] for t in torrents if t.get("hash"))
            if id(client) in target_ids:
                scanned.append((client, torrents))
        # 同一颗种子在多个下载器里都有时，只在「正在做种」的那个里补种（见 _preferred_clients）。
        if not scanned:
            # 收窄到目标下载器后，如果这台读不到任何种子（连不上 / 列表为空），
            # 后面所有分支都会静默跳过 —— 用户只会看到「上次运行」停在旧时间。
            wants = self._target_wants()
            wanted = "、".join(wants)
            logger.warn(f"没有扫描到任何种子（{f'目标下载器 {wanted}' if wanted else '全部下载器'}），"
                        f"本轮不会加种。检查下载器连通性与「已完成」列表")
            if wanted and all_hashes:
                logger.warn(f"目标下载器 `{wanted}` 读不到种子，但其它下载器有 {len(all_hashes)} 颗 —— "
                            f"重点查目标机的地址/账号，或它是不是被选成了空客户端")
            self.save_data("scan_empty", {
                "at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "target": wanted,
                "others": len(all_hashes)})
        preferred = self._preferred_clients(scanned)
        if len(scanned) > 1:
            logger.info(f"下载器 {len(scanned)} 个；同一颗种子跨客户端的归属已按「谁在做种」决定")
        for client, torrents in scanned:
            if self._event.is_set():
                break
            hashes = [t["hash"] for t in torrents if t.get("hash")]
            client_hashes = set(hashes)
            by_hash, err = self._match(hashes)
            if err:
                logger.error(err)
                by_hash = {}
            by_hash = self._match_with_source_variants(client, torrents, hashes, by_hash)
            retry = self._retry_hashes(client.name)
            if retry:
                torrents.sort(key=lambda t: t["hash"] not in retry)
            for torrent in torrents:
                if self._event.is_set():
                    break
                owner = preferred.get(torrent["hash"])
                if owner and owner != client.name:
                    # 这颗归另一个下载器（通常是正在保种的那台），别在这里重复加
                    continue
                hits = by_hash.get(torrent["hash"]) or []
                # 只补 Rousi Pro：客户端有同一份文件（来源别的站），把 Rousi Pro 那份种子拉回来补种。
                rousi_hits = [h for h in hits if h.get("via") == "source_info_hash"]
                # 客户端已经有这颗 Rousi Pro种（同一 info_hash）时不必再拉：qB 会直接回 Fails.（重复种子）。
                kept = [h for h in rousi_hits if (h.get("info_hash") or "").lower() not in all_hashes]
                if len(kept) != len(rousi_hits):
                    stats["already"] = stats.get("already", 0) + (len(rousi_hits) - len(kept))
                rousi_hits = kept
                stats["matched"] += 1 if hits else 0
                if rousi_hits:
                    hit = rousi_hits[0]
                    key = f"{client.name}:rousi:{hit.get('id')}"
                    if key in done:
                        info_hash = (hit.get("info_hash") or "").lower()
                        if info_hash and info_hash not in client_hashes and info_hash not in dead:
                            # 记过、但客户端里已经没有这颗（用户删了 / 之前被清掉）：
                            # 「记过」不能当成永久结论，否则这颗种子永远补不回来。
                            logger.info(f"{client.name}：{info_hash[:8]} 记过但客户端里已没有，撤销记忆重新补种")
                            self._forget(key)
                            done.discard(key)
                        else:
                            stats["skipped"] += 1
                            continue
                    if self._budget_left() <= 0:
                        logger.info("已达到每小时辅种上限（只统计成功添加的种子），结束本次")
                        self._finish(stats)
                        return
                    if not torrent.get("save_path"):
                        stats["skipped"] += 1
                        self._detail(client, torrent, "跳过", "未获取到原任务保存目录")
                        continue
                    if any(c.has(hit["info_hash"]) for c in all_clients):
                        stats["already"] += 1
                        all_hashes.add(hit["info_hash"])
                        continue
                    data = self._download_rousi(int(hit.get("id")), str(hit.get("info_hash") or "").lower())
                    if not data:
                        stats["failed"] += 1
                        self._queue_failure(client.name, key, torrent["hash"])
                        continue
                    if self._place(client, data, torrent, key, stats, "added",
                                   (hit.get("info_hash") or "").lower()):
                        done.add(key)
                        all_hashes.add(hit["info_hash"].lower())
                        if torrent["hash"] in retry:
                            self._save_pending([item for item in self._pending() if item.get("key") != key])
        self._finish(stats)

    def _finish(self, stats: Dict[str, int]) -> None:
        self.save_data("last_run", {"at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), **stats})
        try:
            self.save_data("last_details", (getattr(self, "_run_details", None) or [])[:20])
        except Exception:
            pass
        logger.info(f"Rousi Pro 辅种完成：{stats}")
        if stats.get("already"):
            logger.info(f"其中 {stats['already']} 个在客户端里已经有了（同一 info_hash），直接跳过")
        if self._notify and (stats["added"] or stats["failed"]):
            self.post_message(
                mtype=NotificationType.SiteMessage,
                title="【Rousi Pro辅种】任务完成",
                text=(f"匹配：{stats['matched']}\nRousi Pro 补种：{stats['added']}\n"
                      + f"重复跳过：{stats.get('duplicate', 0)}\n校验失败后降级成功：{stats.get('retried', 0)}\n"
                      + f"跳过：{stats['skipped']}\n失败：{stats['failed']}"
                      + (f"\n客户端已有：{stats['already']}" if stats.get("already") else "")
                      + (f"\n待下一轮重试：{len(self._pending())} 个" if self._pending() else "")),
            )

    # ---------------- 运行状态 ----------------

    def get_state(self) -> bool:
        # 本插件只做辅种，这里只看辅种开关
        return bool(self._enabled and self._crossseed_enabled and self._api_key)

    def get_service(self) -> List[Dict[str, Any]]:
        services: List[Dict[str, Any]] = []
        if self._enabled and self._crossseed_enabled and self._cron:
            services.append({
                "id": "RousiCrossSeed",
                "name": "Rousi Pro自动辅种",
                "trigger": _cron_trigger(self._cron, "0 0 * * *"),
                "func": self.auto_seed,
                "kwargs": {},
            })
        return services

    def stop_service(self) -> None:
        self._event.set()

    # ---------------- 插件页面 / API / 表单 ----------------

    # 视觉语言：Rousi Pro「信号台」
    # 不用通用的四张统计卡 + 蓝色提示条 + 表格模板：改成暗色品牌头图、一条式指标轨、
    # 链路图、巡检状态列表、纵向时间线；主色走在站方红 #D0021B 上，深浅主题都自适应。
    _LOGO_URI = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAADAAAAAwCAYAAABXAvmHAAAG1ElEQVR42u2YTWxcVxXHf+fcN+MZx/UXdmI7aR0gqkJIvxSkNhISRUQhLUiwaSTUCljBgrLpik3lmAViV8GmCJWvIiE1LQWJpkCEKAtUVWHSCOIQiCqRjzZJP2LXCYk98969h8W7z36MHDNJnFLQHOnpzbx5c8//fP3PuRe60pWudKUr71cxEAO5mTqSm7XwFCjAs7kRBpjk9/8Nz79X0VjrCIgBAtZgfCQhjGX0VB3NWdj0hnA4NZC1jISspdcFMKbkiPv+pwjyVRHuFqgYnDN4bj7Yjz/JuXfW1GNrnTZH3OQDztLvVJEtPipQhIAtLBhPZrYwfR+zF9cqErpG4FXADjG6QUL6tSq6xSNZE3wLfAtLHVKviHyp5mqfWK1W3nMDyiAc1c0idpfHLMVQcAIugC5gptiQBtvTYLw3el/eFxFYXkx6QKuxmLW0uAqYgXqR7YPU+wqK/W+xkBTeEwhFFJRwLsCbihtVgg8RdPR2UEQDrL9Ic8Dg7WioY7kWrrlX6HVGTYAQFeu+mEp3cfZUIOz3hGYNqSg4Xc4TMwgJjIpm90gONhPwAkHy9ZYa4M2IQBHusJTy4AGbjhGZhmYjyJMtCQOIPKLIsEFFc8JR8j8MB9PHDrsNCy3fe2gdvnWRerYe3xJeawI2BTq9rGdNaFSWa5aNwL3AZuBdoAEcB9JC8Sts6a+51sd8sPsh26pIvwqDikwajMXF3kyxU87kLbC5AK8H5ZV1vu/lrZx4p1OavRYDLALfB+wEKvHZG8ATwI+A5kPgns0jwwzbqlVatTmuVBxJter8PZnZNxT9eAJiEV/I8zINcNmbHUiNb97L2RNFc2QVQ6TDnA/AB4EfAvev8M5bwKPAc4BMxYcrpcERxnebytNVZDRbwp4DrYAEhNTsZ87co3dyeu4/pZN2CF6BPdHzAUjj3cfP64GHgWEgTOfgzUANdD+4Rj5SiCc9KvB3EJU4O4X8siakClYR2Z251k5iuFdreJ1WfA3YFgtX4l3jvaDBD0cDKFFiEAh7we/IGccWSBe9cTrkCwkgmkdADRKfN8DeYPrRTjp1pwYEoHmVXCyeZazOHGIgfWCCeFk5g83yZwbWlGvsA1ryqpYKV4BF4BBwpWSQj1d0Jq+SN6el+Wg/uCKNYjfGMdyTiN0KhmEBCAGCj9GqgmRwQUOlAVipW5exabsBBdhQAtUuvwd+Ed9LSulTAWaAHwAXAZ2KHXpvqUkJZAZ4t7gzwHaNtZWAq+Tzh9aQJMWutMx+ukg4EseNwoIyNitNAkuFCtAXAbWAyyv0gFsj23wO+ECMTAP4LvCH2EllOh8v3HEmBuew0V5cf9PJoFq2o4I8osi2qDQopAI+YKmHM6BPD4dLT00yP1emZGAdUI2k8c/SjAXAAPAg8OnIKGeBA8DvSi8XRqwDJuN7l4FTkUaXdmPHGJtsqe0Vc7sQuS1B6g7ryWBAkLphWUY4iskfTey8IPMq9rp5OZ4weHI7f22VekAfsAv4DDARdf0WeBGYB+gHvhW/WCmV3gYeB+qlSFyt6KWYYf7G+NaGTPx6Rjcu/kU32oxusmPxOqobw591IrwqE785zqY7XmZTfYZtVSutayAP5alJ1P14xBJK+OYj5v4E+DLwxWiIL9XDCPB14BjwfFtRa5mRLFJmgw8NLMriYzXRPQJ4LATMIh2GBHEOZlvqn/qIP3u0naEA2ZfnfbH2AxHDSBu2/oj5fBIb0FCJTaREiyOxgR2IuSfLfWcpLFYYpDQ3m9guAUuxzPJiF1lOLwlwoeY5ZiCHIdkBfl+pb5Si3BN1j0Qs2jZQDgEPKzDeRk/SRlUbYihDWy0YYKFE5gLDoLcETAyci+CXac4sYOfq9F4QsF9FlprOWcra+k496uYq2BwwrsD5tvyy0vdizml2MjclMGvYpfxF8z4fJ8xyD2JgZvKngM4XY8IqM1oz6qYNUxnjeQWeiUUhxXwff3TABeAgsFBKn3ZNVmjMSE5h9pIi1FDV6NkEo46oh5POJc/fzmtNa6ujNu9L1HkwYnAlA4pamAeecXGWHwHujHlXhOld4HtxTG6t5vnpuAn5AvMLX2HgpEm4XZDNku/IRBANhDMZ8u27/ZkXyEfaTraPp4Fe4I54L7BdAX4CPFGkxTDweWA3MBrT6oV4XSpVfyeHW3aY0S2m1b1q4T4VrXuzf5jqz2u+/6USx1uHe5BbgM/GayxS6kHgl8Bs+zgxFIt66Hr2zVbqBw12VE4wNtrgtvEXGe6/zvPRsu4yNmn/XVYoUr3OcxtZCegNHO6u1EBXwvtvFKU3euhURCNOozd6/rOm2LrSla50pSv/P/IvPi7Ox84p1PAAAAAASUVORK5CYII="

    _PAGE_CSS = """
    .rcs-root {
        --rcs-red: #d0021b; --rcs-green: #2fa84f; --rcs-amber: #e08a00;
        --rcs-ink: rgb(var(--v-theme-on-surface, 31, 35, 41));
        --rcs-mute: rgba(var(--v-theme-on-surface, 31, 35, 41), .58);
        --rcs-line: rgba(var(--v-theme-on-surface, 31, 35, 41), .10);
        display: flex; flex-direction: column; gap: 12px; color: var(--rcs-ink); padding-bottom: 24px;
    }
    .rcs-root *, .rcs-root *::before, .rcs-root *::after { box-sizing: border-box; }
    .rcs-root svg { width: 16px; height: 16px; display: block; flex: 0 0 auto; }
    .rcs-metric .lbl svg { width: 13px; height: 13px; opacity: .8; }
    .rcs-chk__dot svg { width: 14px; height: 14px; }
    .rcs-node > svg { width: 17px; height: 17px; color: var(--rcs-mute); }
    .rcs-chev svg { width: 18px; height: 18px; }
    .rcs-retry svg { width: 13px; height: 13px; color: var(--rcs-amber); }
    .rcs-notice svg { width: 16px; height: 16px; margin-top: 2px; opacity: .85; }
    .rcs-root a { color: var(--rcs-red); text-decoration: none; font-weight: 600; }
    .rcs-root a:hover { text-decoration: underline; }

    /* 顶部品牌条 */
    .rcs-hero {
        position: relative; overflow: hidden; border-radius: 18px; padding: 18px 20px 0; color: #fff;
        background: radial-gradient(130% 190% at 88% -20%, rgba(208, 2, 27, .62) 0%, rgba(208, 2, 27, 0) 58%),
                    linear-gradient(135deg, #14161b 0%, #1e2129 55%, #2a1a1f 100%);
        box-shadow: 0 10px 28px rgba(15, 17, 22, .16);
    }
    .rcs-hero--slim { padding-bottom: 18px; }
    .rcs-hero::after {
        content: ""; position: absolute; inset: 0; pointer-events: none; opacity: .30;
        background-image: radial-gradient(rgba(255, 255, 255, .22) 1px, transparent 1px); background-size: 16px 16px;
        -webkit-mask-image: linear-gradient(115deg, transparent 42%, #000 100%);
        mask-image: linear-gradient(115deg, transparent 42%, #000 100%);
    }
    .rcs-hero__top { position: relative; z-index: 1; display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
    .rcs-logo-tile {
        width: 44px; height: 44px; border-radius: 12px; background: #fff; flex: 0 0 auto;
        display: flex; align-items: center; justify-content: center; box-shadow: 0 4px 14px rgba(0, 0, 0, .25);
    }
    .rcs-logo-tile img { width: 34px; height: 34px; display: block; }
    .rcs-title { font-size: 1.16rem; font-weight: 800; letter-spacing: .2px; line-height: 1.25; }
    .rcs-ver {
        font-size: .66rem; font-weight: 600; padding: 2px 8px; border-radius: 999px; margin-left: 7px;
        background: rgba(255, 255, 255, .14); border: 1px solid rgba(255, 255, 255, .18); vertical-align: 2px;
    }
    .rcs-sub { margin-top: 3px; font-size: .78rem; color: rgba(255, 255, 255, .66); }
    .rcs-hero__right { margin-left: auto; display: flex; flex-direction: column; align-items: flex-end; gap: 5px; }
    .rcs-status {
        display: inline-flex; align-items: center; gap: 6px; font-size: .76rem; font-weight: 600;
        padding: 4px 11px; border-radius: 999px; border: 1px solid transparent; white-space: nowrap;
    }
    .rcs-status i { width: 7px; height: 7px; border-radius: 50%; background: currentColor; }
    .rcs-status--ok { color: #7ff0a3; background: rgba(47, 168, 79, .18); border-color: rgba(127, 240, 163, .28); }
    .rcs-status--warn { color: #ffcf7a; background: rgba(224, 138, 0, .20); border-color: rgba(255, 207, 122, .28); }
    .rcs-status--idle { color: rgba(255, 255, 255, .72); background: rgba(255, 255, 255, .08); border-color: rgba(255, 255, 255, .14); }
    .rcs-updated { font-size: .7rem; color: rgba(255, 255, 255, .45); }

    /* 指标轨 */
    .rcs-metrics {
        position: relative; z-index: 1; display: grid; grid-template-columns: repeat(4, minmax(0, 1fr));
        margin-top: 16px; border-top: 1px solid rgba(255, 255, 255, .10);
    }
    .rcs-metric { padding: 12px 14px 15px; min-width: 0; }
    .rcs-metric:first-child { padding-left: 2px; }
    .rcs-metric + .rcs-metric { border-left: 1px solid rgba(255, 255, 255, .10); padding-left: 16px; }
    .rcs-metric .lbl { display: flex; align-items: center; gap: 5px; font-size: .7rem; color: rgba(255, 255, 255, .55); letter-spacing: .3px; white-space: nowrap; }
    .rcs-metric .val { margin-top: 5px; font-size: 1.45rem; font-weight: 800; line-height: 1.05; color: #fff; font-variant-numeric: tabular-nums; }
    .rcs-metric .val.time { font-size: 1.05rem; padding-top: 3px; }
    .rcs-metric .val.ok { color: #6fe690; }
    .rcs-metric .val.warn { color: #ffca6b; }
    .rcs-metric .val.bad { color: #ff7b86; }
    .rcs-metric .note { margin-top: 4px; font-size: .68rem; color: rgba(255, 255, 255, .45); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }

    /* 操作条 */
    .rcs-actions { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .rcs-actions .rcs-hint { margin-right: auto; font-size: .74rem; color: var(--rcs-mute); }

    /* 通用卡片 */
    .rcs-card {
        background: rgba(var(--v-theme-on-surface, 31, 35, 41), .032);
        border: 1px solid var(--rcs-line); border-radius: 14px; padding: 14px 16px;
    }
    .rcs-card-h, .rcs-details > summary { display: flex; align-items: center; gap: 10px; }
    .rcs-ic {
        width: 30px; height: 30px; border-radius: 9px; flex: 0 0 auto; font-size: 16px;
        display: inline-flex; align-items: center; justify-content: center;
        background: rgba(208, 2, 27, .10); color: var(--rcs-red);
    }
    .rcs-card-t { min-width: 0; flex: 1; }
    .rcs-card-title { font-size: .92rem; font-weight: 700; line-height: 1.3; }
    .rcs-card-sub { font-size: .72rem; color: var(--rcs-mute); margin-top: 1px; }
    .rcs-badge {
        font-size: .7rem; font-weight: 600; padding: 2px 9px; border-radius: 999px; white-space: nowrap;
        background: rgba(var(--v-theme-on-surface, 31, 35, 41), .07); color: var(--rcs-mute);
    }
    .rcs-empty { font-size: .78rem; color: var(--rcs-mute); padding: 4px 0 2px; line-height: 1.6; }
    .rcs-ok { color: var(--rcs-green); }
    .rcs-warn { color: var(--rcs-amber); }
    .rcs-bad { color: var(--rcs-red); }

    /* 提示条 */
    .rcs-notice {
        display: flex; gap: 9px; align-items: flex-start; padding: 10px 14px; border-radius: 12px;
        border: 1px solid var(--rcs-line); border-left: 3px solid var(--rcs-amber);
        background: rgba(224, 138, 0, .08); font-size: .8rem; line-height: 1.55;
    }
    .rcs-notice--bad { border-left-color: var(--rcs-red); background: rgba(208, 2, 27, .07); }
    .rcs-notice b { font-weight: 700; }

    /* 两栏区 */
    .rcs-grid { display: grid; grid-template-columns: minmax(0, 1.05fr) minmax(0, .95fr); gap: 12px; align-items: start; }

    /* 链路图 */
    .rcs-flow {
        display: flex; align-items: center; gap: 10px; flex-wrap: wrap; padding: 12px;
        border-radius: 12px; border: 1px dashed var(--rcs-line);
        background: rgba(var(--v-theme-on-surface, 31, 35, 41), .022);
    }
    .rcs-flow__targets { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; min-width: 0; flex: 1; }
    .rcs-node {
        display: flex; align-items: center; gap: 8px; padding: 7px 11px; border-radius: 10px; min-width: 0;
        background: rgb(var(--v-theme-surface, 255, 255, 255)); border: 1px solid var(--rcs-line);
        box-shadow: 0 2px 8px rgba(15, 17, 22, .05);
    }
    .rcs-node b { font-size: .82rem; font-weight: 700; display: block; line-height: 1.25; }
    .rcs-node small { font-size: .66rem; color: var(--rcs-mute); display: block; margin-top: 1px; }
    .rcs-node--api { border-color: rgba(208, 2, 27, .28); }
    .rcs-node--api img { width: 22px; height: 22px; display: block; flex: 0 0 auto; }
    .rcs-node--ghost { border-style: dashed; box-shadow: none; background: transparent; }
    .rcs-arrow { flex: 0 0 auto; display: flex; flex-direction: column; align-items: center; gap: 3px; color: var(--rcs-red); font-size: .64rem; font-weight: 700; min-width: 66px; }
    .rcs-arrow i { display: block; height: 1px; width: 100%; position: relative; background: linear-gradient(90deg, rgba(208, 2, 27, .12), var(--rcs-red)); }
    .rcs-arrow i::after { content: ""; position: absolute; right: -1px; top: -3.5px; border: 3.5px solid transparent; border-left-color: var(--rcs-red); }
    .rcs-kv { margin-top: 10px; display: flex; flex-direction: column; gap: 5px; }
    .rcs-kv__row { display: flex; gap: 8px; font-size: .78rem; line-height: 1.55; }
    .rcs-kv__row .k { flex: 0 0 76px; color: var(--rcs-mute); }
    .rcs-kv__row .v { flex: 1; min-width: 0; word-break: break-word; }

    /* 巡检列表 */
    .rcs-chk { display: flex; gap: 10px; padding: 9px 0; border-top: 1px solid var(--rcs-line); }
    .rcs-chk:first-child { border-top: 0; padding-top: 2px; }
    .rcs-chk__dot { width: 24px; height: 24px; border-radius: 50%; flex: 0 0 auto; font-size: 14px; margin-top: 1px; display: inline-flex; align-items: center; justify-content: center; }
    .rcs-chk--ok .rcs-chk__dot { background: rgba(47, 168, 79, .14); color: #1f8a3f; }
    .rcs-chk--warn .rcs-chk__dot { background: rgba(224, 138, 0, .14); color: #c47a00; }
    .rcs-chk--err .rcs-chk__dot { background: rgba(208, 2, 27, .12); color: var(--rcs-red); }
    .rcs-chk--info .rcs-chk__dot { background: rgba(var(--v-theme-on-surface, 31, 35, 41), .08); color: var(--rcs-mute); }
    .rcs-chk__body { min-width: 0; flex: 1; }
    .rcs-chk__name { font-size: .84rem; font-weight: 700; line-height: 1.35; }
    .rcs-chk__detail { font-size: .74rem; color: var(--rcs-mute); margin-top: 1px; word-break: break-word; line-height: 1.5; }

    /* 时间线 */
    .rcs-details { margin: 0; }
    .rcs-details > summary { list-style: none; cursor: pointer; }
    .rcs-details > summary::-webkit-details-marker { display: none; }
    .rcs-chev { margin-left: 2px; color: var(--rcs-mute); font-size: 18px; line-height: 1; transition: transform .18s ease; }
    .rcs-details[open] > summary .rcs-chev { transform: rotate(180deg); }
    .rcs-tl { margin-top: 10px; }
    .rcs-tl__item { display: flex; gap: 10px; padding: 8px 0; }
    .rcs-tl__item + .rcs-tl__item { border-top: 1px dashed var(--rcs-line); }
    .rcs-tl__dot { width: 8px; height: 8px; border-radius: 50%; margin-top: 6px; flex: 0 0 auto; background: var(--rcs-mute); }
    .rcs-tl__item--ok .rcs-tl__dot { background: var(--rcs-green); }
    .rcs-tl__item--warn .rcs-tl__dot { background: var(--rcs-amber); }
    .rcs-tl__item--bad .rcs-tl__dot { background: var(--rcs-red); }
    .rcs-tl__main { min-width: 0; flex: 1; }
    .rcs-tl__top { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .rcs-tl__name { font-size: .82rem; font-weight: 600; word-break: break-all; line-height: 1.4; }
    .rcs-tag { font-size: .66rem; font-weight: 700; padding: 1px 8px; border-radius: 999px; white-space: nowrap; background: rgba(var(--v-theme-on-surface, 31, 35, 41), .07); color: var(--rcs-mute); }
    .rcs-tag--ok { background: rgba(47, 168, 79, .14); color: #1f8a3f; }
    .rcs-tag--warn { background: rgba(224, 138, 0, .14); color: #b06f00; }
    .rcs-tag--bad { background: rgba(208, 2, 27, .10); color: var(--rcs-red); }
    .rcs-tl__sub { margin-top: 2px; font-size: .72rem; color: var(--rcs-mute); word-break: break-word; line-height: 1.5; }

    /* 待重试 */
    .rcs-chips { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 8px; }
    .rcs-retry {
        display: inline-flex; align-items: center; gap: 6px; font-size: .74rem; padding: 4px 10px;
        border-radius: 999px; border: 1px solid rgba(224, 138, 0, .28); background: rgba(224, 138, 0, .09);
    }
    .rcs-retry code { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: .68rem; opacity: .75; }

    /* 引导步骤 */
    .rcs-steps { display: flex; flex-direction: column; gap: 10px; margin-top: 4px; }
    .rcs-step { display: flex; gap: 11px; align-items: flex-start; }
    .rcs-step > b {
        width: 24px; height: 24px; border-radius: 8px; flex: 0 0 auto; font-size: .76rem; font-weight: 800;
        display: inline-flex; align-items: center; justify-content: center;
        background: rgba(208, 2, 27, .10); color: var(--rcs-red); margin-top: 1px;
    }
    .rcs-step b.t { display: block; font-size: .84rem; font-weight: 700; line-height: 1.4; color: var(--rcs-ink); }
    .rcs-step small { display: block; font-size: .75rem; color: var(--rcs-mute); line-height: 1.6; margin-top: 1px; }

    @media (max-width: 860px) {
        .rcs-grid { grid-template-columns: 1fr; }
        .rcs-metrics { grid-template-columns: repeat(2, minmax(0, 1fr)); }
        .rcs-metric { padding-left: 2px; }
        .rcs-metric + .rcs-metric { padding-left: 12px; }
        .rcs-metric:nth-child(3) { border-left: 0; padding-left: 2px; }
        .rcs-metric:nth-child(n+3) { border-top: 1px solid rgba(255, 255, 255, .10); }
        .rcs-hero__right { align-items: flex-start; margin-left: 0; }
    }
    """

    @staticmethod
    def _h(value: Any) -> str:
        """HTML 转义，所有拼进页面片段的动态文本都要先过这里。"""
        return escape("" if value is None else str(value), quote=True)

    @staticmethod
    def _api_event(endpoint: str, method: str = "post") -> Dict[str, Any]:
        """插件页按钮事件：宿主前端只识别 click 里的 api / method / params。"""
        return {"click": {"api": f"plugin/{RousiCrossSeed.__name__}/{endpoint}",
                          "method": method, "params": {}}}

    def _page_onboarding(self) -> List[dict]:
        """没拿到 API Key 时的引导页：同样是 Rousi Pro 风格，而不是两行裸文字。"""
        hero = (
            '<div class="rcs-hero rcs-hero--slim"><div class="rcs-hero__top">'
            f'<div class="rcs-logo-tile"><img src="{self._LOGO_URI}" alt="Rousi Pro"></div>'
            f'<div><div class="rcs-title">Rousi Pro 辅种<span class="rcs-ver">v{self._h(self.plugin_version)}</span></div>'
            '<div class="rcs-sub">info_hash 直连反查 · 只补 Rousi Pro</div></div>'
            '<div class="rcs-hero__right"><span class="rcs-status rcs-status--idle"><i></i>等待配置 API Key</span></div>'
            '</div></div>'
        )
        steps = (
            '<div class="rcs-card"><div class="rcs-card-h">'
            '<span class="rcs-ic"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 3.5c2.8 1.8 4.5 4.8 4.5 8.2l-1.8 2H9.3l-1.8-2c0-3.4 1.7-6.4 4.5-8.2z"/><circle cx="12" cy="9.6" r="1.4"/><path d="M9 16.2c-1.8.9-2.1 2.7-2.1 4 1.2 0 3-.5 4-2"/><path d="M15 16.2c1.8.9 2.1 2.7 2.1 4-1.2 0-3-.5-4-2"/></svg></span>'
            '<div class="rcs-card-t"><div class="rcs-card-title">三步开始辅种</div>'
            '<div class="rcs-card-sub">还没拿到 Rousi Pro 的 API Key（pgk_…），按下面顺序配一次就行</div></div></div>'
            '<div class="rcs-steps">'
            '<div class="rcs-step"><b>1</b><div><b class="t">创建一把 API Key</b>'
            f'<small>到 <a href="{ROUSI_KEY_PAGE}" target="_blank" rel="noopener">rousi.pro 账户设置 → API Key</a> 新建，'
            'scope 勾 <code>profile:read</code>、<code>torrent:read</code>、<code>torrent:download</code>。</small></div></div>'
            '<div class="rcs-step"><b>2</b><div><b class="t">填进 MoviePilot</b>'
            '<small>最省事：在 MP「站点管理」里给 Rousi Pro 站填好 API Key，插件会自动识别，不用回插件里选站；'
            '也可以打开本插件设置，在「API Key（手填兜底）」里粘一把。</small></div></div>'
            '<div class="rcs-step"><b>3</b><div><b class="t">选下载器并保存</b>'
            '<small>在设置页勾选要加种的下载器，保存后会自动做一次连通性检测，结果会显示在运行页。'
            '接口契约见 <a href="https://rousi.pro/docs/integrations/API_V1.md" target="_blank" rel="noopener">站方 API 文档</a>。</small></div></div>'
            '</div></div>'
        )
        return [
            {"component": "style", "text": self._PAGE_CSS},
            {"component": "div", "props": {"class": "rcs-root"}, "content": [
                {"component": "div", "props": {"class": "rcs-hero-host"}, "html": hero},
                {"component": "div", "props": {"class": "rcs-card-host"}, "html": steps},
            ]},
        ]

    def get_page(self) -> Optional[List[dict]]:
        if not self._api_key:
            return self._page_onboarding()
        last = self.get_data("last_run") or {}
        if not isinstance(last, dict):
            last = {}
        report = self.get_data("test_report") or self._test_report or {}
        # 丢弃老版本遗留的检测报告（没有 schema 标记或版本不符），避免升级后残留误导。
        if not isinstance(report, dict) or report.get("schema") != self._TEST_REPORT_SCHEMA:
            report = {}
        pending = self._pending()

        added = int(last.get("added", 0) or 0)
        duplicate = int(last.get("duplicate", 0) or 0)
        already = int(last.get("already", 0) or 0)
        failed = int(last.get("failed", 0) or 0)
        skipped_total = duplicate + already
        failed_total = failed + len(pending)
        at = str(last.get("at", "") or "")
        run_short = at[5:16] if len(at) >= 16 else (at or "未运行")
        if not at:
            st_cls, st_text = "idle", "尚未运行"
        elif failed_total:
            st_cls, st_text = "warn", f"本轮有 {failed_total} 项待处理"
        else:
            st_cls, st_text = "ok", "运行正常"
        logo = self._LOGO_URI

        # ── 顶部：品牌条 + 一条式指标轨 ──
        hero = (
            '<div class="rcs-hero"><div class="rcs-hero__top">'
            f'<div class="rcs-logo-tile"><img src="{logo}" alt="Rousi Pro"></div>'
            f'<div><div class="rcs-title">Rousi Pro 辅种<span class="rcs-ver">v{self._h(self.plugin_version)}</span></div>'
            '<div class="rcs-sub">info_hash 直连反查 · 只补 Rousi Pro</div></div>'
            f'<div class="rcs-hero__right"><span class="rcs-status rcs-status--{st_cls}"><i></i>{self._h(st_text)}</span>'
            f'<span class="rcs-updated">上次运行 {self._h(at or "—")}</span></div>'
            '</div><div class="rcs-metrics">'
            f'<div class="rcs-metric"><span class="lbl"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M12 7.5V12l3 1.8"/></svg>上次运行</span>'
            f'<div class="val time">{self._h(run_short)}</div><div class="note">v{self._h(self.plugin_version)}</div></div>'
            f'<div class="rcs-metric"><span class="lbl"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 3.5v11"/><path d="M7.5 10.5L12 15l4.5-4.5"/><path d="M4 20h16"/></svg>本轮补种</span>'
            f'<div class="val{" ok" if added else ""}">{added}</div><div class="note">Rousi Pro 种子回填</div></div>'
            f'<div class="rcs-metric"><span class="lbl"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M9 8.5l5 3.5-5 3.5z" fill="currentColor" stroke="none"/><path d="M16 8.5v7"/></svg>跳过 / 已有</span>'
            f'<div class="val{" warn" if skipped_total else ""}">{skipped_total}</div>'
            f'<div class="note">重复 {duplicate} · 客户端已有 {already}</div></div>'
            f'<div class="rcs-metric"><span class="lbl"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 3l7 2.8v5.7c0 4.1-2.9 7.3-7 9.5-4.1-2.2-7-5.4-7-9.5V5.8z"/><path d="M12 8v4.2"/><circle cx="12" cy="15.4" r=".7" fill="currentColor" stroke="none"/></svg>失败 / 待重试</span>'
            f'<div class="val{" bad" if failed_total else ""}">{failed_total}</div>'
            f'<div class="note">失败 {failed} · 待重试 {len(pending)}</div></div>'
            '</div></div>'
        )

        actions = {
            "component": "div", "props": {"class": "rcs-actions"}, "content": [
                {"component": "span", "props": {"class": "rcs-hint"},
                 "text": "保存配置后这里会自动刷新；也可以手动跑一轮或重新检测。"},
                {"component": "VBtn", "props": {"size": "small", "variant": "outlined", "rounded": "pill",
                 "color": "#D0021B", "prepend-icon": "mdi-stethoscope"}, "text": "重新检测",
                 "events": self._api_event("test", "get")},
                {"component": "VBtn", "props": {"size": "small", "variant": "flat", "rounded": "pill",
                 "color": "#D0021B", "prepend-icon": "mdi-play"}, "text": "立即辅种一轮",
                 "events": self._api_event("run", "post")},
            ],
        }

        notices: List[str] = []
        if last.get("reason"):
            notices.append(
                '<div class="rcs-notice"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M12 11v6"/><circle cx="12" cy="7.4" r=".8" fill="currentColor" stroke="none"/></svg>'
                f'<div><b>上一轮没加种：</b>{self._h(last["reason"])}</div></div>')

        # ── 链路卡：目标解析 + 在线下载器 ──
        try:
            live_clients = self._clients()
        except Exception as err:
            live_clients = []
            logger.info(f"读取下载器列表失败：{type(err).__name__}: {err}")
        live_names = [c.name for c in live_clients]
        wants = self._target_wants()
        matched, problems = [], []
        if wants and live_clients:
            matched, problems, _ = self._resolve_targets(live_clients)
        notice = self.get_data("upgrade_notice") or ""
        notice = notice.strip() if isinstance(notice, str) else ""

        if wants:
            if not problems and matched:
                count_text = "这一台" if len(matched) == 1 else f"这 {len(matched)} 台"
                target_text = (f"{' + '.join(wants)} → {', '.join(c.name for c in matched)}"
                               f"（只往{count_text}加种）")
                target_cls = "rcs-ok"
            else:
                detail = '；'.join(problems) if problems else '目标没匹配到任何下载器'
                target_text = (f"{' + '.join(wants)}：{detail}，本轮不会加种。"
                               f"可用：{', '.join(live_names) or '（读不到）'}")
                target_cls = "rcs-bad"
        elif notice:
            target_text, target_cls = notice, "rcs-warn"
        else:
            target_text, target_cls = "还没勾选下载器，请到设置页「下载器」选一下", "rcs-warn"

        if matched:
            nodes_html = "".join(
                '<div class="rcs-node rcs-node--dl"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="4" y="4" width="16" height="6.2" rx="1.8"/><rect x="4" y="13.8" width="16" height="6.2" rx="1.8"/><path d="M8 7.1h.01"/><path d="M8 16.9h.01"/></svg>'
                f'<div><b>{self._h(c.name)}</b><small>下载器 · 辅种目标</small></div></div>'
                for c in matched)
        else:
            nodes_html = ('<div class="rcs-node rcs-node--ghost"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="4" y="4" width="16" height="6.2" rx="1.8"/><rect x="4" y="13.8" width="16" height="6.2" rx="1.8"/><path d="M3 3l18 18"/></svg>'
                          '<div><b>未匹配到下载器</b><small>本轮不会加种</small></div></div>')
        mp_row = ""
        if getattr(self, "_mp_enum_error", ""):
            mp_row = ('<div class="rcs-kv__row"><span class="k">MP 接口</span>'
                      f'<span class="v rcs-warn">多下载器接口不可用（{self._h(self._mp_enum_error)}），只列默认下载器</span></div>')

        chain = (
            '<div class="rcs-card"><div class="rcs-card-h">'
            '<span class="rcs-ic"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="5.5" cy="12" r="2.2"/><circle cx="18.5" cy="5.5" r="2.2"/><circle cx="18.5" cy="18.5" r="2.2"/><path d="M7.5 11l8.8-4.5"/><path d="M7.5 13l8.8 4.5"/></svg></span>'
            '<div class="rcs-card-t"><div class="rcs-card-title">辅种链路</div>'
            '<div class="rcs-card-sub">扫描已完成种子 → info_hash 反查 → 回填 Rousi Pro 种子</div></div>'
            f'<span class="rcs-badge">{len(live_clients)} 台在线</span></div>'
            '<div class="rcs-flow">'
            f'<div class="rcs-node rcs-node--api"><img src="{logo}" alt="">'
            '<div><b>Rousi Pro</b><small>开放 API · Bearer Key</small></div></div>'
            '<div class="rcs-arrow"><span>info_hash</span><i></i></div>'
            f'<div class="rcs-flow__targets">{nodes_html}</div></div>'
            '<div class="rcs-kv">'
            f'<div class="rcs-kv__row"><span class="k">辅种目标</span><span class="v {target_cls}">{self._h(target_text)}</span></div>'
            f'<div class="rcs-kv__row"><span class="k">在线下载器</span><span class="v">{self._h(" · ".join(live_names) if live_names else "（读不到下载器）")}</span></div>'
            f'{mp_row}</div></div>'
        )

        # ── 巡检卡：连通性检测（列表式，不用表格）──
        kind_svg = {
            "ok": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 12.5l4.5 4.5L19 6.5"/></svg>',
            "warn": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 4l9 16H3z"/><path d="M12 10v4"/><circle cx="12" cy="17" r=".7" fill="currentColor" stroke="none"/></svg>',
            "err": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M6 6l12 12"/><path d="M18 6L6 18"/></svg>',
            "info": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M12 11v6"/><circle cx="12" cy="7.4" r=".8" fill="currentColor" stroke="none"/></svg>',
        }
        checks_html = ""
        check_count = 0
        if report:
            lines = [report.get("rousi", "")] + (report.get("clients") or [])
            lines = [x for x in lines if x]
            check_count = len(lines)
            for line in lines:
                if line.startswith("ℹ"):
                    kind = "info"
                elif line.startswith("⚠") or "⚠" in line[:3]:
                    kind = "warn"
                elif line.startswith("❌"):
                    kind = "err"
                else:
                    kind = "ok"
                cleaned = line.lstrip("✅⚠❌ℹ \ufe0f").strip()
                name, detail = cleaned, ""
                for sep in ("：", ":"):
                    if sep in cleaned:
                        name, detail = cleaned.split(sep, 1)
                        name, detail = name.strip(), detail.strip()
                        break
                checks_html += (
                    f'<div class="rcs-chk rcs-chk--{kind}"><span class="rcs-chk__dot">'
                    f'{kind_svg[kind]}</span><div class="rcs-chk__body">'
                    f'<div class="rcs-chk__name">{self._h(name)}</div>'
                    f'<div class="rcs-chk__detail">{self._h(detail)}</div></div></div>')
            check_sub = f"最近检测 {self._h(report.get('at', ''))}"
        else:
            checks_html = '<div class="rcs-empty">还没有检测记录。保存一次配置，或点上方「重新检测」。</div>'
            check_sub = "尚未检测"
        check_card = (
            '<div class="rcs-card"><div class="rcs-card-h">'
            '<span class="rcs-ic"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 12h4l2-6 4 12 2-6h6"/></svg></span>'
            '<div class="rcs-card-t"><div class="rcs-card-title">连通性检测</div>'
            f'<div class="rcs-card-sub">{check_sub}</div></div>'
            f'<span class="rcs-badge">{check_count} 项</span></div>{checks_html}</div>'
        )

        tstate = self.get_data("target_state") or {}
        if isinstance(tstate, dict) and not tstate.get("ok") and tstate.get("problems"):
            notices.append(
                '<div class="rcs-notice rcs-notice--bad"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M8.2 3.5h7.6l4.7 4.7v7.6l-4.7 4.7H8.2l-4.7-4.7V8.2z"/><path d="M12 8v4.6"/><circle cx="12" cy="15.8" r=".7" fill="currentColor" stroke="none"/></svg>'
                '<div><b>辅种目标下载器不可用：</b>'
                f'{self._h("；".join(str(x) for x in tstate["problems"]))}。到设置页「下载器」重新选一下。</div></div>')

        # ── 本轮明细：纵向时间线（可折叠）──
        details = self.get_data("last_details") or []
        log_head = (
            '<div class="rcs-card-h"><span class="rcs-ic"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M9 6h11"/><path d="M9 12h11"/><path d="M9 18h11"/><circle cx="4.5" cy="6" r="1.1" fill="currentColor" stroke="none"/><circle cx="4.5" cy="12" r="1.1" fill="currentColor" stroke="none"/><circle cx="4.5" cy="18" r="1.1" fill="currentColor" stroke="none"/></svg></span>'
            '<div class="rcs-card-t"><div class="rcs-card-title">本轮明细</div>'
            '<div class="rcs-card-sub">每颗种子的处理结果与原因</div></div></div>'
        )
        if isinstance(details, list) and details:
            items_html = ""
            for x in details[:20]:
                result = str(x.get("result", ""))
                if any(k in result for k in ("补种", "成功", "已添加")):
                    kind = "ok"
                elif any(k in result for k in ("失败", "错误")):
                    kind = "bad"
                elif any(k in result for k in ("重复", "跳过", "已有")):
                    kind = "warn"
                else:
                    kind = "info"
                ts = str(x.get("at", ""))
                ts_short = ts[11:19] if len(ts) >= 19 else ts
                note = str(x.get("note", "") or "")
                sub = f"{self._h(ts_short)} · {self._h(x.get('client', ''))}"
                if note:
                    sub += f" · {self._h(note)}"
                items_html += (
                    f'<div class="rcs-tl__item rcs-tl__item--{kind}"><span class="rcs-tl__dot"></span>'
                    '<div class="rcs-tl__main"><div class="rcs-tl__top">'
                    f'<span class="rcs-tl__name">{self._h(str(x.get("name", ""))[:80])}</span>'
                    f'<span class="rcs-tag rcs-tag--{kind}">{self._h(result or "—")}</span></div>'
                    f'<div class="rcs-tl__sub">{sub}</div></div></div>')
            open_attr = " open" if len(details) <= 6 else ""
            log_card = (
                f'<div class="rcs-card"><details class="rcs-details"{open_attr}><summary>{log_head}'
                f'<span class="rcs-badge">{min(len(details), 20)} 条</span>'
                '<span class="rcs-chev"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M6 9l6 6 6-6"/></svg></span></summary>'
                f'<div class="rcs-tl">{items_html}</div></details></div>'
            )
        else:
            log_card = ('<div class="rcs-card">' + log_head +
                        '<div class="rcs-empty">还没有明细。跑过一轮后，成功 / 跳过 / 失败的原因会列在这里。</div></div>')

        # ── 待重试 ──
        retry_card = ""
        if pending:
            chips_html = "".join(
                '<span class="rcs-retry"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M20 11.5a8 8 0 1 0-2.2 6.2"/><path d="M20 5.5v6h-6"/></svg>'
                f'{self._h(x.get("client", "?"))}<code>{self._h(x.get("key", ""))}</code></span>'
                for x in pending[-8:])
            retry_card = (
                '<div class="rcs-card"><div class="rcs-card-h">'
                '<span class="rcs-ic"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M20 11.5a8 8 0 1 0-2.2 6.2"/><path d="M20 5.5v6h-6"/></svg></span>'
                '<div class="rcs-card-t"><div class="rcs-card-title">下一轮优先重试</div>'
                '<div class="rcs-card-sub">上一轮没加上种的种子，下一轮会占用预算优先重试</div></div>'
                f'<span class="rcs-badge">{len(pending)} 颗</span></div>'
                f'<div class="rcs-chips">{chips_html}</div></div>')

        body: List[Dict[str, Any]] = [
            {"component": "div", "props": {"class": "rcs-hero-host"}, "html": hero},
            actions,
        ]
        for n in notices:
            body.append({"component": "div", "props": {"class": "rcs-notice-host"}, "html": n})
        body.append({"component": "div", "props": {"class": "rcs-grid"}, "content": [
            {"component": "div", "props": {"class": "rcs-cell"}, "html": chain},
            {"component": "div", "props": {"class": "rcs-cell"}, "html": check_card},
        ]})
        body.append({"component": "div", "props": {"class": "rcs-cell"}, "html": log_card})
        if retry_card:
            body.append({"component": "div", "props": {"class": "rcs-cell"}, "html": retry_card})

        return [
            {"component": "style", "text": self._PAGE_CSS},
            {"component": "div", "props": {"class": "rcs-root"}, "content": body},
        ]

    def api_run(self) -> Dict[str, Any]:
        """插件页「立即辅种一轮」按钮：后台触发一轮，立即返回标准响应信封。

        MP 前端校验所有按钮 API 的响应必须是 {success, message, data} 三键信封，
        直接暴露返回 None 的 auto_seed 会被判成「服务器返回了无效响应」。
        """
        if not self._api_key:
            return {"success": False, "message": "请先配置 Rousi Pro API Key", "data": None}
        threading.Thread(target=self._run_once, daemon=True).start()
        return {"success": True, "message": "已触发一轮辅种，稍后刷新可见本轮明细", "data": None}

    def api_test(self) -> Dict[str, Any]:
        """插件页「重新检测」按钮：跑一次连通性检测，返回标准响应信封。"""
        report = self.run_tests()
        return {"success": True, "message": "连通性检测已完成", "data": report}

    def get_api(self) -> List[Dict[str, Any]]:
        return [
            {
                "path": "/run",
                "endpoint": self.api_run,
                "methods": ["POST"],
                "auth": "bear",
                "summary": "立即执行一次辅种",
                "description": "手动触发一次辅种任务（仍然遵守每小时上限）",
            },
            {
                "path": "/test",
                "endpoint": self.api_test,
                "methods": ["GET", "POST"],
                "auth": "bear",
                "summary": "检测 Rousi Pro API Key / 下载器连通性",
                "description": "返回 Rousi Pro API Key 与每个 MP 下载器的连接结果；结果也会显示在插件页",
            },
        ]

    # 配置页样式：和运行页同一套 Rousi「信号台」语言——暗色品牌条 + 红色强调 + 分组卡片，
    # 不用整条蓝色 VAlert 提示条，也不做 ①②③ 编号。
    _FORM_CSS = """
    .rcs-form { display: flex; flex-direction: column; gap: 14px; }
    .rcs-form *, .rcs-form *::before, .rcs-form *::after { box-sizing: border-box; }
    .rcs-fhero {
        position: relative; overflow: hidden; display: flex; align-items: center; gap: 12px;
        border-radius: 16px; padding: 14px 16px; color: #fff;
        background: radial-gradient(120% 190% at 92% -20%, rgba(208, 2, 27, .60), rgba(208, 2, 27, 0) 58%),
                    linear-gradient(135deg, #14161b 0%, #1f222a 60%, #2a1a1f 100%);
        box-shadow: 0 8px 22px rgba(15, 17, 22, .14);
    }
    .rcs-fhero::after {
        content: ""; position: absolute; inset: 0; pointer-events: none; opacity: .28;
        background-image: radial-gradient(rgba(255, 255, 255, .22) 1px, transparent 1px); background-size: 15px 15px;
        -webkit-mask-image: linear-gradient(115deg, transparent 45%, #000 100%);
        mask-image: linear-gradient(115deg, transparent 45%, #000 100%);
    }
    .rcs-fhero__logo {
        width: 38px; height: 38px; flex: 0 0 auto; display: block; object-fit: contain;
        background: #fff; border-radius: 11px; padding: 5px; position: relative; z-index: 1;
    }
    .rcs-fhero__t { min-width: 0; flex: 1; position: relative; z-index: 1; }
    .rcs-fhero__title { font-size: 1rem; font-weight: 800; line-height: 1.3; letter-spacing: .2px; }
    .rcs-fhero__sub { margin-top: 2px; font-size: .73rem; color: rgba(255, 255, 255, .66); line-height: 1.45; }
    .rcs-fhero__ver {
        position: relative; z-index: 1; flex: 0 0 auto; font-size: .68rem; font-weight: 600;
        padding: 2px 8px; border-radius: 999px; background: rgba(255, 255, 255, .14);
        border: 1px solid rgba(255, 255, 255, .18);
    }
    .rcs-fcard {
        border: 1px solid rgba(var(--v-theme-on-surface, 31, 35, 41), .10);
        background: rgba(var(--v-theme-on-surface, 31, 35, 41), .028);
        border-radius: 14px; padding: 14px 16px 12px;
    }
    .rcs-fhead { display: flex; align-items: center; gap: 10px; margin-bottom: 8px; }
    .rcs-fic {
        width: 30px; height: 30px; border-radius: 9px; flex: 0 0 auto;
        display: inline-flex; align-items: center; justify-content: center; background: rgba(208, 2, 27, .10);
    }
    .rcs-ft { min-width: 0; flex: 1; }
    .rcs-ftitle { font-size: .9rem; font-weight: 700; line-height: 1.3; }
    .rcs-fsub { margin-top: 1px; font-size: .72rem; line-height: 1.45; color: rgba(var(--v-theme-on-surface, 31, 35, 41), .58); }
    .rcs-fnote {
        margin: 2px 0 8px; padding: 2px 0 2px 9px; font-size: .72rem; line-height: 1.55;
        border-left: 2px solid rgba(208, 2, 27, .45); color: rgba(var(--v-theme-on-surface, 31, 35, 41), .56);
    }
    .rcs-ffoot {
        display: flex; align-items: center; gap: 7px; padding: 2px 2px 0;
        font-size: .74rem; color: rgba(var(--v-theme-on-surface, 31, 35, 41), .56);
    }
    .rcs-ffoot i { font-size: 15px; color: var(--rcs-red, #d0021b); }
    .rcs-form .v-row { margin-top: 0 !important; margin-bottom: 0 !important; }
    .rcs-form .v-col { padding-top: 4px !important; padding-bottom: 4px !important; }
    .rcs-form .v-label { font-weight: 500; }
    """

    @staticmethod
    def _form_card(icon: str, title: str, sub: str, body: List[Dict[str, Any]],
                   note: str = "") -> Dict[str, Any]:
        """配置页分组卡片：红底小图标 + 标题 + 一句说明 + 字段。"""
        content: List[Dict[str, Any]] = [
            {"component": "div", "props": {"class": "rcs-fhead"}, "content": [
                {"component": "div", "props": {"class": "rcs-fic"}, "content": [
                    {"component": "VIcon", "props": {"size": "small", "color": "#D0021B"}, "text": icon}]},
                {"component": "div", "props": {"class": "rcs-ft"}, "content": [
                    {"component": "div", "props": {"class": "rcs-ftitle"}, "text": title},
                    {"component": "div", "props": {"class": "rcs-fsub"}, "text": sub},
                ]},
            ]},
        ]
        if note:
            content.append({"component": "div", "props": {"class": "rcs-fnote"}, "text": note})
        content.extend(body)
        return {"component": "div", "props": {"class": "rcs-fcard"}, "content": content}

    @staticmethod
    def _fprops(**kw: Any) -> Dict[str, Any]:
        """配置页字段统一外观：描边、大圆角、Rousi 红焦点色。"""
        base: Dict[str, Any] = {"variant": "outlined", "density": "comfortable",
                                "color": "#D0021B", "rounded": "lg"}
        if "persistent_hint" in kw:
            base["persistent-hint"] = kw.pop("persistent_hint")
        base.update(kw)
        return base

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        """设置页排版：品牌条 → 运行开关 → 站点与凭证 → 下载器 → 调度与配额 → 标签与校验。

        只重排、不改字段名：每个 `model` 都对应 init_plugin 读的那个键，defaults 与之一一对应。
        """
        default_site = self._mp_site_id or self._find_rousi_site()[0] or ""

        hero = {"component": "div", "props": {"class": "rcs-fhero"}, "content": [
            {"component": "img", "props": {"src": self._LOGO_URI, "class": "rcs-fhero__logo", "alt": "Rousi Pro"}},
            {"component": "div", "props": {"class": "rcs-fhero__t"}, "content": [
                {"component": "div", "props": {"class": "rcs-fhero__title"}, "text": "Rousi Pro 辅种 · 运行配置"},
                {"component": "div", "props": {"class": "rcs-fhero__sub"},
                 "text": "扫描已完成种子 → info_hash 反查 → 回填 Rousi Pro 种子"},
            ]},
            {"component": "span", "props": {"class": "rcs-fhero__ver"}, "text": f"v{self.plugin_version}"},
        ]}

        switches = self._form_card(
            "mdi-toggle-switch-outline", "运行开关",
            "总开关、辅种开关、通知与单次运行；关掉总开关后下面都不跑",
            [
                {"component": "VRow", "content": [
                    {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                        {"component": "VSwitch", "props": {"model": "enabled", "label": "启用插件",
                         "color": "#D0021B", "inset": True}}]},
                    {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                        {"component": "VSwitch", "props": {"model": "crossseed_enabled", "label": "启用辅种",
                         "color": "#D0021B", "inset": True}}]},
                    {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                        {"component": "VSwitch", "props": {"model": "notify", "label": "任务结果通知",
                         "color": "#D0021B", "inset": True}}]},
                    {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                        {"component": "VSwitch", "props": {"model": "onlyonce", "label": "立即运行一次",
                         "color": "#D0021B", "inset": True, "persistent-hint": True,
                         "hint": "无视总开关跑一轮（需已填 API Key），3 秒后执行，跑完自动关掉"}}]},
                ]},
            ],
            note="异常与 API Key 失效提醒始终发送，不受「任务结果通知」影响。",
        )

        cred = self._form_card(
            "mdi-key-variant", "站点与凭证",
            "先读 MP 站点管理里选中的 Rousi Pro 站令牌，站点没填时再用手填的 API Key",
            [
                {"component": "VRow", "content": [
                    {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [
                        {"component": "VSelect", "props": self._fprops(
                            model="mp_site_id", label="MP 站点管理里的 Rousi Pro 站",
                            items=self._mp_site_options(), clearable=True,
                            hint="默认选中自动识别到的 Rousi Pro 站；确认一下，不对可以改")}]},
                    {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [
                        {"component": "VTextField", "props": self._fprops(
                            model="api_key", label="API Key（手填兜底）", type="password",
                            hint="站点管理没填时才用这里；到站方账户设置 → API Key 创建 Key")}]},
                ]},
                {"component": "VRow", "content": [
                    {"component": "VCol", "props": {"cols": 12}, "content": [
                        {"component": "VTextField", "props": self._fprops(
                            model="proxy", label="HTTP 代理（可选，仅用于连接 Rousi Pro）",
                            persistent_hint=True,
                            hint="留空=自动继承 MP 容器的 PROXY_HOST 出网代理；填 http://IP:端口 手动指定；填 direct 强制直连",
                            placeholder="留空自动 / http://192.168.1.1:7890 / direct")}]},
                ]},
                {"component": "div", "props": {"class": "rcs-fnote"},
                 "text": "Key 形式为 pgk_…，放在 Authorization: Bearer 请求头里；scope 需要 profile:read、torrent:read、torrent:download。直连到 rousi.pro 频繁超时时填代理即可，不影响下载器与其它站点。"},
            ],
        )

        downloader = self._form_card(
            "mdi-server-network", "下载器",
            "从 MP「设置 → 下载器」里已配置的实例中选，种子只补进选中的下载器",
            [
                {"component": "VRow", "content": [
                    {"component": "VCol", "props": {"cols": 12}, "content": [
                        {"component": "VSelect", "props": self._fprops(
                            model="mp_target_clients", label="辅种目标下载器（可多选）",
                            items=self._mp_downloader_options(), multiple=True, chips=True,
                            hint="选中即只往这几台加种；名字解析不到或有歧义时本轮不加种")}]},
                ]},
            ],
        )

        schedule = self._form_card(
            "mdi-calendar-clock", "调度与配额",
            "多久跑一次、每小时最多补多少；插件固定只补 Rousi Pro",
            [
                {"component": "VRow", "content": [
                    {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [
                        {"component": "VTextField", "props": self._fprops(
                            model="cron", label="辅种运行间隔（cron，5 段）", persistent_hint=True,
                            hint="默认 0 0 * * * = 每日 00:00；例 0 */1 * * * = 每小时。只接受 5 段，写错回落到每日 0 点",
                            placeholder="0 0 * * *")}]},
                    {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [
                        {"component": "VTextField", "props": self._fprops(
                            model="max_per_hour", label="每小时上限（0 = 不限）", type="number", min=0,
                            persistent_hint=True, hint="按滚动 60 分钟窗口统计成功添加数")}]},
                ]},
            ],
        )

        behavior = self._form_card(
            "mdi-tag-multiple-outline", "标签与校验",
            "补进来的种子打什么标签，以及校验失败时怎么降级重试",
            [
                {"component": "VRow", "content": [
                    {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                        {"component": "VTextField", "props": self._fprops(
                            model="add_label", label="辅种标签（可留空）", placeholder="cross-seed")}]},
                    {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                        {"component": "VTextField", "props": self._fprops(
                            model="extra_tags", label="额外标签（逗号分隔）", placeholder="Rousi Pro,辅种")}]},
                    {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                        {"component": "VSwitch", "props": {"model": "inherit_tags", "label": "继承原种子标签",
                         "color": "#D0021B", "inset": True, "persistent-hint": True,
                         "hint": "把原种子的标签一起带过去"}}]},
                    {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                        {"component": "VSwitch", "props": {"model": "retry_failed", "label": "失败下轮先重试",
                         "color": "#D0021B", "inset": True, "persistent-hint": True,
                         "hint": "上一轮失败的种子下轮优先重试，占当轮预算"}}]},
                ]},
                {"component": "VRow", "content": [
                    {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [
                        {"component": "VSwitch", "props": {"model": "skip_check", "label": "辅种：跳过校验",
                         "color": "#D0021B", "inset": True, "persistent-hint": True,
                         "hint": "默认关。开了客户端直接认为文件完整；文件不在磁盘会 missingFiles，不会自动重下。"}}]},
                    {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [
                        {"component": "VSwitch", "props": {"model": "fallback_skip_check",
                         "label": "校验失败降级为跳过校验重试",
                         "color": "#D0021B", "inset": True, "persistent-hint": True,
                         "hint": "默认关。建议保留文件校验。Transmission 不支持跳过校验。"}}]},
                ]},
            ],
        )

        footer = {"component": "div", "props": {"class": "rcs-ffoot"}, "content": [
            {"component": "VIcon", "props": {"size": "x-small", "color": "#D0021B"}, "text": "mdi-information-outline"},
            {"component": "span", "text": "保存后自动做一次连通性检测；运行结果、链路状态和本轮明细都在插件运行页查看。"},
        ]}

        return [
            {
                "component": "VForm",
                "content": [
                    {"component": "style", "text": self._FORM_CSS},
                    {"component": "div", "props": {"class": "rcs-form"}, "content": [
                        hero, switches, cred, downloader, schedule, behavior, footer,
                    ]},
                ],
            }
        ], {
            "enabled": False, "crossseed_enabled": True, "onlyonce": False,
            "notify": True, "cron": "0 0 * * *",
            "api_key": "", "proxy": "", "mp_site_id": default_site,
            "skip_check": False, "max_per_hour": 0,
            "add_label": "", "extra_tags": "", "inherit_tags": True,
            "mp_target_clients": [],
            "fallback_skip_check": False, "retry_failed": True,
            "limit_dl_kib": 0, "limit_up_kib": 0, "limit_lines": "",
        }


class _MPClient(_Client):
    """把 MoviePilot 的下载器模块包成统一接口。"""

    def __init__(self, name: str, list_func, add_func, delete_func=None, list_all_func=None):
        self.name = name
        self._list = list_func
        self._add = add_func
        self._list_all = list_all_func
        self._delete = delete_func
        self._instance = getattr(list_func, "__self__", None)
        self._torrent_files = None
        self._export_warned = False

    def export(self, info_hash: str) -> bytes:
        """通过已配置的 qB 导出，或从显式挂载的只读种子目录读取。"""
        if not _HEX40.fullmatch(info_hash):
            return b""
        qb = getattr(self._instance, "qbc", None)
        if qb is not None:
            try:
                data = qb.torrents_export(torrent_hash=info_hash)
                if isinstance(data, bytes) and data:
                    return data
            except Exception:
                pass
        directory = os.getenv("ROUSI_TORRENT_DIR")
        if directory:
            try:
                if self._torrent_files is None:
                    self._torrent_files = {}
                    for path in Path(directory).glob("*.torrent"):
                        suffix = path.stem.rsplit(".", 1)[-1].lower()
                        if len(suffix) in (16, 40) and not path.is_symlink() and path.is_file():
                            self._torrent_files[suffix] = path
                path = self._torrent_files.get(info_hash) or self._torrent_files.get(info_hash[:16])
                if path and not path.is_symlink():
                    with path.open("rb") as stream:
                        return stream.read((17 << 20) + 1)
            except OSError:
                pass
        if not self._export_warned:
            logger.warn(f"{self.name} 无法导出部分原种，请检查 qB 导出接口或 ROUSI_TORRENT_DIR 只读挂载")
            self._export_warned = True
        return b""

    def list_completed(self) -> List[Dict[str, Any]]:
        out = []
        try:
            for torrent in self._list() or []:
                # qBittorrent 模块给的是 dict，Transmission 给的是对象，这里统一。
                if isinstance(torrent, dict):
                    hash_str = torrent.get("hash") or torrent.get("hashString") or ""
                    name = torrent.get("name") or ""
                    save_path = torrent.get("save_path") or torrent.get("download_dir") or ""
                    category = torrent.get("category") or ""
                    size = torrent.get("size") or torrent.get("total_size") or 0
                    if size < (torrent.get("total_size") or 0):
                        continue  # 已完成选集不代表整个种子完整
                    # 手动指定路径（auto_tmm=False）的种子不再于扫描阶段跳过：
                    # 早期为防 MP 自动分类改目录而一刀切跳过，结果 MP 开了自动分类管理时
                    # 会把整台下载器的手动路径种子全过滤掉、本轮扫不到任何种子。
                    # 改为在 add() 阶段按 auto_tmm 决定是否传 category，手动路径只靠
                    # download_dir=原保存目录落盘（见 _MPClient.add）。
                    tags = torrent.get("tags") or torrent.get("tag") or ""
                else:
                    hash_str = getattr(torrent, "hash", None) or getattr(torrent, "hash_string", None) or getattr(torrent, "hashString", "") or ""
                    name = getattr(torrent, "name", "") or ""
                    save_path = getattr(torrent, "save_path", "") or getattr(torrent, "download_dir", "") or ""
                    category = getattr(torrent, "category", "") or ""
                    size = getattr(torrent, "total_size", None) or getattr(torrent, "size", 0) or 0
                    if (getattr(torrent, "size_when_done", size) or 0) < size:
                        continue
                    tags = getattr(torrent, "tags", "") or getattr(torrent, "labels", "") or getattr(torrent, "tag", "") or ""
                state = torrent.get("state", "") if isinstance(torrent, dict) else getattr(torrent, "status", "")
                if isinstance(torrent, dict):
                    added_on = torrent.get("added_on") or 0
                else:
                    added_on = getattr(torrent, "date_added", None) or getattr(torrent, "added_date", None) or 0
                if not hash_str:
                    continue
                if isinstance(tags, (list, tuple)):
                    tags = ",".join(str(t) for t in tags)
                auto_tmm = bool(torrent.get("auto_tmm")) if isinstance(torrent, dict) else False
                out.append({"hash": str(hash_str).lower(), "name": name,
                            "save_path": save_path, "category": category, "size": size,
                            "tags": str(tags or ""), "state": str(state or ""),
                            "added_on": added_on, "auto_tmm": auto_tmm})
        except Exception as err:
            logger.error(f"MP 下载器 {self.name} 读取失败：{err}")
        return out

    def has(self, info_hash: str) -> bool:
        """检查所有状态，包含暂停、下载和校验中的目标。"""
        if not info_hash:
            return False
        if self._list_all:
            try:
                rows, error = self._list_all(ids=[info_hash])
                if not error:
                    return bool(rows)
            except (TypeError, ValueError):
                pass
        cached = getattr(self, "_hash_cache", None)
        if cached is None or time.time() - getattr(self, "_hash_cache_at", 0) > 30:
            cached = {t.get("hash") for t in self.list_completed() if t.get("hash")}
            self._hash_cache, self._hash_cache_at = cached, time.time()
        return str(info_hash).lower() in cached

    def add(self, torrent: bytes, save_path: str, skip_check: bool, label: str = "",
            hash_hint: str = "", category: str = "", auto_tmm: bool = False) -> str:
        """MP 的下载器模块把多余参数透传给 qB/TR，这里必须显式要求「跳过校验」和标签。

        之前只传了 content/download_dir —— 于是「跳过校验」形同虚设（每次都要重校验），
        标签也全丢（补进来的种子在 qB 里是「无标签」）。

        category 只在原种开着自动种子管理（auto_tmm=True）时沿用（issue #23）：
        自动管理下目录由分类决定，必须沿用原分类否则新种落到别的目录、校验全失败；
        手动指定路径（auto_tmm=False）的种子只靠 download_dir=原保存目录落盘，
        不传 category，避免 MP/qB 开着自动分类时把新种挪到分类目录、改动保存目录。
        """
        kwargs: Dict[str, Any] = {"content": torrent, "download_dir": save_path}
        if hasattr(self._instance, "trc"):
            kwargs["labels"] = [tag for tag in label.split(",") if tag]
        else:
            kwargs["is_skip_checking"] = bool(skip_check)
            if label:
                kwargs["tag"] = label
            if category and auto_tmm:
                kwargs["category"] = category
        try:
            res = self._add(**kwargs)
        except TypeError:
            # 老版本 MP 的 add_torrent 不认 skip_checking/tag：退回最小参数，至少能加上
            try:
                res = self._add(content=torrent, download_dir=save_path)
            except Exception as err:
                logger.error(f"MP 下载器 {self.name} 添加失败：{err}")
                return "fail"
        except Exception as err:
            logger.error(f"MP 下载器 {self.name} 添加失败：{err}")
            return "fail"
        ok = res[0] if isinstance(res, tuple) else res
        # MP 的下载器模块对重复种子一般回 False 或者抛异常，拿不到更细的原因；
        # 有 hash 时再问一次客户端，能区分「已经在」和「真失败」。
        if not ok and hash_hint and self.has(hash_hint):
            return "dup"
        if ok:
            self._hash_cache = None   # 加进去了，缓存作废
        return "ok" if ok else "fail"
