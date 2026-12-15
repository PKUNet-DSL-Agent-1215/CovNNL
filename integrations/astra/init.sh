#!/usr/bin/env sh
set -eu

cd "$(dirname "$0")/../.."
astra=third_party/astra-sim
analytical=extern/network_backend/analytical

git submodule update --init -- "$astra"
# The pinned upstream repositories use SSH URLs for their nested submodules.
git -C "$astra" -c url.https://github.com/.insteadOf=git@github.com: \
    submodule update --init -- "$analytical"
git -C "$astra/$analytical" -c url.https://github.com/.insteadOf=git@github.com: \
    submodule update --init -- extern/yaml-cpp
