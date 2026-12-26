#!/usr/bin/env bash
# Rousi Pro 辅种插件 · 一键安装（在跑 MoviePilot 的宿主机上执行）
#
#   ./install.sh                     # 自动查找 MP 容器并安装
#   MP_CONTAINER=moviepilot ./install.sh
#   ./install.sh uninstall           # 卸载
#   curl -fsSL <raw>/install.sh | bash
set -euo pipefail

REPO_RAW="https://raw.githubusercontent.com/fandongfox/moviepilot-plugin-rousicrossseed/main"
PID="rousicrossseed"
DEST="/app/app/plugins/${PID}"

find_container() {
  if [ -n "${MP_CONTAINER:-}" ]; then echo "$MP_CONTAINER"; return; fi
  local name
  name=$(docker ps --format '{{.Names}}' | grep -iE 'moviepilot|^mp$' | head -1 || true)
  if [ -z "$name" ]; then
    echo "未找到 MoviePilot 容器，请用 MP_CONTAINER=容器名 指定" >&2
    exit 1
  fi
  echo "$name"
}

C=$(find_container)

case "${1:-install}" in
  uninstall)
    docker exec "$C" rm -rf "$DEST"
    docker restart "$C" >/dev/null
    echo "已卸载，容器 $C 已重启。"
    ;;
  install)
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    mkdir -p "$tmp/$PID"
    echo "拉取插件 ..."
    curl -fsSL "$REPO_RAW/plugins.v2/$PID/__init__.py" -o "$tmp/$PID/__init__.py"
    docker exec "$C" test -d /app/app/plugins || {
      echo "容器内没有 /app/app/plugins，可能不是 MoviePilot v2 容器" >&2; exit 1; }
    docker exec "$C" rm -rf "$DEST"
    docker cp "$tmp/$PID" "$C:$DEST"
    docker restart "$C" >/dev/null
    echo "安装完成，容器 $C 已重启。"
    echo
    echo "下一步：MoviePilot → 插件 → 启用「Rousi Pro 辅种」。"
    echo "首次配置：在 rousi.pro「账户设置 → API Key」建一把勾 profile:read / torrent:read / torrent:download 的 pgk_ Key，"
    echo "填进 MP 站点管理的 Rousi Pro 站，或直接在插件设置里手填。"
    ;;
  *)
    echo "用法: $0 [install|uninstall]" >&2
    exit 2
    ;;
esac
