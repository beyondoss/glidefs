#!/usr/bin/env bash
# apt-get update for CI jobs. The runner image ships a packages.microsoft.com
# source that Microsoft has stopped signing; its 403 fails every `apt-get update`
# (exit 100). We use none of its packages, so drop that source first. Anything
# else that fails to update still fails the step.
set -euo pipefail
shopt -s nullglob
for f in /etc/apt/sources.list.d/*; do
  if grep -q 'packages\.microsoft\.com' "$f"; then
    echo "removing unsigned third-party apt source: $f"
    sudo rm -f -- "$f"
  fi
done
if grep -q 'packages\.microsoft\.com' /etc/apt/sources.list 2>/dev/null; then
  sudo sed -i '\#packages\.microsoft\.com#d' /etc/apt/sources.list
fi
sudo apt-get update
