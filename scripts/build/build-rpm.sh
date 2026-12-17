#!/usr/bin/env bash

set -e

# 版本号优先取环境变量 VERSION，其次取 -v 参数，最后用默认值
VERSION="${VERSION:-1.5.0}"
PKG_NAME="redka"

while getopts "v:h" opt; do
    case $opt in
        v) VERSION="$OPTARG" ;;
        h) echo "Usage: $0 [-v VERSION]" && exit 0 ;;
        *) exit 1 ;;
    esac
done
shift $((OPTIND -1))

SCRIPTS_DIR="$(dirname "$(realpath "$0")")"
PROJECT_DIR="$(cd "${SCRIPTS_DIR}/../.." && pwd)"

OS_VERSION_ID=$(. /etc/os-release && echo "${VERSION_ID}")
OS_ID=$(. /etc/os-release && echo "${ID}")
ARCH=$(uname -m)
PKG_ARCH="${ARCH}"
case "${PKG_ARCH}" in
    x86_64) PKG_ARCH="amd64" ;;
    aarch64) PKG_ARCH="arm64" ;;
    armv7l) PKG_ARCH="armhf" ;;
esac

## Check binary, it is produced by "make build"
BINARY="${PROJECT_DIR}/build/redka"
if [ ! -x "${BINARY}" ]; then
    echo "Error: ${BINARY} not found, please run: make build VERSION=\"${VERSION}\"" >&2
    exit 1
fi

## Build RPM package
DEST_DIR="${SCRIPTS_DIR}/dist"
rm -rf "${DEST_DIR}"
mkdir -p "${DEST_DIR}"

mkdir -p "${DEST_DIR}/BUILD/usr/local/bin"
mkdir -p "${DEST_DIR}/BUILD/usr/local/etc/redka"
mkdir -p "${DEST_DIR}/BUILD/etc/systemd/system"
mkdir -p "${DEST_DIR}/BUILD/usr/share/licenses/redka"

install -m 755 "${PROJECT_DIR}/build/redka" "${DEST_DIR}/BUILD/usr/local/bin/redka"
install -m 644 "${SCRIPTS_DIR}/redka.yaml" "${DEST_DIR}/BUILD/usr/local/etc/redka/redka.example.yaml"
install -m 644 "${SCRIPTS_DIR}/redka.service" "${DEST_DIR}/BUILD/etc/systemd/system/redka.service"
install -m 644 "${PROJECT_DIR}/LICENSE" "${DEST_DIR}/BUILD/usr/share/licenses/redka/LICENSE"
install -m 644 "${PROJECT_DIR}/NOTICE" "${DEST_DIR}/BUILD/usr/share/licenses/redka/NOTICE"
install -m 644 "${PROJECT_DIR}/THIRD_PARTY_LICENSES.md" "${DEST_DIR}/BUILD/usr/share/licenses/redka/THIRD_PARTY_LICENSES.md"

cat > "${DEST_DIR}/SPEC" <<EOF
Name:           ${PKG_NAME}
Version:        ${VERSION}
Release:        ${OS_ID}${OS_VERSION_ID}
Summary:        Database Service
License:        MIT and BSD-3-Clause
URL:            https://github.com/TsMask/redka
BuildArch:      ${ARCH}
Requires(post): systemd
Requires(preun): systemd
Requires(postun): systemd

%description
Redka is a Redis-compatible storage solution that uses a relational database as its backend storage.

%prep
# Nothing to prep

%install
rm -rf %{buildroot}
mkdir -p %{buildroot}/usr/local/bin
mkdir -p %{buildroot}/usr/local/etc/redka
mkdir -p %{buildroot}/etc/systemd/system

install -m 755 %{_builddir}/usr/local/bin/redka %{buildroot}/usr/local/bin/redka
install -m 644 %{_builddir}/usr/local/etc/redka/redka.example.yaml %{buildroot}/usr/local/etc/redka/redka.example.yaml
install -m 644 %{_builddir}/etc/systemd/system/redka.service %{buildroot}/etc/systemd/system/redka.service
mkdir -p %{buildroot}/usr/share/licenses/redka
install -m 644 %{_builddir}/usr/share/licenses/redka/LICENSE %{buildroot}/usr/share/licenses/redka/LICENSE
install -m 644 %{_builddir}/usr/share/licenses/redka/NOTICE %{buildroot}/usr/share/licenses/redka/NOTICE
install -m 644 %{_builddir}/usr/share/licenses/redka/THIRD_PARTY_LICENSES.md %{buildroot}/usr/share/licenses/redka/THIRD_PARTY_LICENSES.md

%pre
# Nothing to pre

%post
if [ ! -f /usr/local/etc/redka/redka.yaml ]; then
    cp /usr/local/etc/redka/redka.example.yaml /usr/local/etc/redka/redka.yaml
fi

if [ -d /run/systemd/system ]; then
    /bin/systemctl daemon-reload > /dev/null 2>&1 || true
    /bin/systemctl enable redka.service > /dev/null 2>&1 || true
fi

%preun
if [ \$1 -eq 0 ]; then
    if [ -d /run/systemd/system ]; then
        /bin/systemctl --no-reload disable redka.service > /dev/null 2>&1 || true
        /bin/systemctl stop redka.service > /dev/null 2>&1 || true
    fi
fi

%postun
if [ \$1 -eq 0 ]; then
    if [ -d /run/systemd/system ]; then
        /bin/systemctl daemon-reload > /dev/null 2>&1 || true
    fi
fi

%files
%defattr(-,root,root,-)
/usr/local/bin/redka
/usr/local/etc/redka/redka.example.yaml
/etc/systemd/system/redka.service
/usr/share/licenses/redka/LICENSE
/usr/share/licenses/redka/NOTICE
/usr/share/licenses/redka/THIRD_PARTY_LICENSES.md

%changelog
* $(date '+%a %b %d %Y') TsMask <https://github.com/TsMask/redka> - ${VERSION}-1
- Initial package release
EOF

cp "${SCRIPTS_DIR}/redka.yaml" "${DEST_DIR}/redka.example.yaml"
cp "${PROJECT_DIR}/build/redka" "${DEST_DIR}/redka"
cp "${SCRIPTS_DIR}/redka.service" "${DEST_DIR}/redka.service"

rpmbuild --define "_topdir ${DEST_DIR}" -bb "${DEST_DIR}/SPEC"

# rpmbuild may append a distribution suffix to Release (Kylin adds ".ky10"),
# so use the produced file instead of reconstructing its name.
RPM_PATH="$(find "${DEST_DIR}/RPMS/${ARCH}" -maxdepth 1 -type f \
    -name "${PKG_NAME}-${VERSION}-*.${ARCH}.rpm" -print -quit)"
if [ -z "${RPM_PATH}" ]; then
    echo "Error: RPM package not found in ${DEST_DIR}/RPMS/${ARCH}" >&2
    exit 1
fi

RPM_NAME="$(basename "${RPM_PATH}")"
PKG_OUTPUT="${RPM_NAME%.${ARCH}.rpm}-${PKG_ARCH}.rpm"
cp "${RPM_PATH}" "${PROJECT_DIR}/build/${PKG_OUTPUT}"
rm -rf "${DEST_DIR}"

echo "${PROJECT_DIR}/build/${PKG_OUTPUT}"
# sudo bash scripts/build/build-rpm.sh -v 1.5.0
