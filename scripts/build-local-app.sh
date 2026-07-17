#!/bin/zsh

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
PROJECT_PATH="$ROOT_DIR/KafkaController.xcodeproj"
SCHEME="${SCHEME:-KafkaController}"
CONFIGURATION="${CONFIGURATION:-Release}"
DERIVED_DATA_PATH="${DERIVED_DATA_PATH:-/tmp/KafkaControllerDerivedData}"
BUILD_DIR="$DERIVED_DATA_PATH/Build/Products/$CONFIGURATION"
APP_NAME="KafkaController.app"
APP_PATH="$BUILD_DIR/$APP_NAME"
# INSTALL_APP_PATH 是新名称；未设置时继续接受旧版 OUTPUT_APP_PATH，保证已有自动化脚本无需立即修改。
INSTALL_APP_PATH="${INSTALL_APP_PATH:-${OUTPUT_APP_PATH:-/Applications/$APP_NAME}}"
ZIP_PATH="${ZIP_PATH:-$ROOT_DIR/dist/KafkaController-local.zip}"
EXPECTED_BUNDLE_IDENTIFIER="${EXPECTED_BUNDLE_IDENTIFIER:-cn.fatcarter.KafkaController}"
EXPECTED_TEAM_IDENTIFIER="${EXPECTED_TEAM_IDENTIFIER:-NQX7QQQY7W}"

INSTALL_PARENT="$(dirname "$INSTALL_APP_PATH")"
ZIP_PARENT="$(dirname "$ZIP_PATH")"
STAGING_APP_PATH="$INSTALL_PARENT/.${APP_NAME}.install.$$"
BACKUP_APP_PATH="$INSTALL_PARENT/.${APP_NAME}.backup.$$"
ENTITLEMENTS_PATH=""
WAS_RUNNING=false
ORIGINAL_APP_BACKED_UP=false
NEW_APP_INSTALLED=false
INSTALL_SUCCEEDED=false

require_command() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "缺少必要命令：$1" >&2
        exit 1
    fi
}

validate_install_path() {
    if [[ "$INSTALL_APP_PATH" != /* || "$INSTALL_APP_PATH" != *.app || "$INSTALL_APP_PATH" == "/" ]]; then
        echo "安装路径必须是绝对 .app 路径：$INSTALL_APP_PATH" >&2
        exit 1
    fi
}

read_team_identifier() {
    codesign -d --verbose=4 "$1" 2>&1 \
        | awk -F= '/^TeamIdentifier=/{team=$2} END{print team}'
}

validate_app_bundle() {
    local app_path="$1"
    local info_plist="$app_path/Contents/Info.plist"
    local bundle_identifier
    local team_identifier
    local sandbox_enabled

    if [[ ! -d "$app_path" || ! -f "$info_plist" ]]; then
        echo "应用包不存在或结构不完整：$app_path" >&2
        return 1
    fi

    codesign --verify --deep --strict --verbose=2 "$app_path"

    bundle_identifier="$(/usr/libexec/PlistBuddy -c 'Print :CFBundleIdentifier' "$info_plist")"
    if [[ "$bundle_identifier" != "$EXPECTED_BUNDLE_IDENTIFIER" ]]; then
        echo "Bundle ID 校验失败：期望 $EXPECTED_BUNDLE_IDENTIFIER，实际 $bundle_identifier" >&2
        return 1
    fi

    team_identifier="$(read_team_identifier "$app_path")"
    if [[ "$team_identifier" != "$EXPECTED_TEAM_IDENTIFIER" ]]; then
        echo "Team ID 校验失败：期望 $EXPECTED_TEAM_IDENTIFIER，实际 ${team_identifier:-未签名}" >&2
        return 1
    fi

    codesign -d --entitlements :- "$app_path" >"$ENTITLEMENTS_PATH" 2>/dev/null
    sandbox_enabled="$(/usr/libexec/PlistBuddy -c 'Print :com.apple.security.app-sandbox' "$ENTITLEMENTS_PATH" 2>/dev/null || true)"
    if [[ "$sandbox_enabled" != "true" ]]; then
        echo "沙盒权限校验失败：应用未启用 com.apple.security.app-sandbox" >&2
        return 1
    fi
}

is_app_running() {
    [[ "$(osascript -e "application id \"$EXPECTED_BUNDLE_IDENTIFIER\" is running" 2>/dev/null)" == "true" ]]
}

quit_running_app() {
    local remaining_attempts=20

    osascript -e "tell application id \"$EXPECTED_BUNDLE_IDENTIFIER\" to quit"
    while is_app_running && (( remaining_attempts > 0 )); do
        sleep 0.25
        remaining_attempts=$((remaining_attempts - 1))
    done

    if is_app_running; then
        echo "应用未能在超时时间内正常退出，已取消安装且未修改现有应用。" >&2
        return 1
    fi
}

cleanup() {
    local exit_code=$?

    trap - EXIT

    rm -rf "$STAGING_APP_PATH"
    if [[ -n "$ENTITLEMENTS_PATH" ]]; then
        rm -f "$ENTITLEMENTS_PATH"
    fi

    if [[ "$INSTALL_SUCCEEDED" != true && ("$ORIGINAL_APP_BACKED_UP" == true || "$NEW_APP_INSTALLED" == true) ]]; then
        echo "安装失败，正在恢复原应用。" >&2
        if [[ "$NEW_APP_INSTALLED" == true ]]; then
            rm -rf "$INSTALL_APP_PATH"
        fi
        if [[ "$ORIGINAL_APP_BACKED_UP" == true && (-e "$BACKUP_APP_PATH" || -L "$BACKUP_APP_PATH") ]]; then
            mv "$BACKUP_APP_PATH" "$INSTALL_APP_PATH"
        fi
        if [[ "$WAS_RUNNING" == true && -d "$INSTALL_APP_PATH" ]]; then
            open "$INSTALL_APP_PATH" || true
        fi
    else
        rm -rf "$BACKUP_APP_PATH"
    fi

    exit "$exit_code"
}

require_command xcodebuild
require_command codesign
require_command ditto
require_command osascript
require_command open
require_command awk
validate_install_path
ENTITLEMENTS_PATH="$(mktemp -t KafkaController-entitlements)"
trap cleanup EXIT

mkdir -p "$ROOT_DIR/dist" "$ZIP_PARENT"
rm -f "$ZIP_PATH"

echo "==> 构建本地 Release 应用"
xcodebuild \
    -project "$PROJECT_PATH" \
    -scheme "$SCHEME" \
    -configuration "$CONFIGURATION" \
    -destination "platform=macOS" \
    -derivedDataPath "$DERIVED_DATA_PATH" \
    build

if [[ ! -d "$APP_PATH" ]]; then
    echo "构建已结束，但未找到应用包：$APP_PATH" >&2
    exit 1
fi

# 所有身份与权限检查都在退出旧应用之前完成，构建异常不会影响当前正在使用的版本。
echo "==> 校验 Bundle ID、Team ID、签名和沙盒权限"
validate_app_bundle "$APP_PATH"

echo "==> 生成本地分发压缩包"
ditto -c -k --keepParent "$APP_PATH" "$ZIP_PATH"

if [[ ! -d "$INSTALL_PARENT" ]]; then
    mkdir -p "$INSTALL_PARENT"
fi
if [[ ! -w "$INSTALL_PARENT" ]]; then
    echo "安装目录不可写：$INSTALL_PARENT。脚本不会使用 sudo，请调整目录权限或通过 INSTALL_APP_PATH 指定可写位置。" >&2
    exit 1
fi

echo "==> 准备安装到 $INSTALL_APP_PATH"
rm -rf "$STAGING_APP_PATH" "$BACKUP_APP_PATH"
ditto "$APP_PATH" "$STAGING_APP_PATH"
validate_app_bundle "$STAGING_APP_PATH"

if is_app_running; then
    WAS_RUNNING=true
    echo "==> 正常退出当前运行中的应用"
    quit_running_app
fi

if [[ -e "$INSTALL_APP_PATH" ]]; then
    mv "$INSTALL_APP_PATH" "$BACKUP_APP_PATH"
    ORIGINAL_APP_BACKED_UP=true
fi
mv "$STAGING_APP_PATH" "$INSTALL_APP_PATH"
NEW_APP_INSTALLED=true
validate_app_bundle "$INSTALL_APP_PATH"
INSTALL_SUCCEEDED=true
rm -rf "$BACKUP_APP_PATH"

if [[ "$WAS_RUNNING" == true ]]; then
    echo "==> 重新打开已安装应用"
    open "$INSTALL_APP_PATH"
fi

echo "==> 本地安装完成"
echo "应用：$INSTALL_APP_PATH"
echo "压缩包：$ZIP_PATH"
