#!/bin/zsh

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
PROJECT_PATH="$ROOT_DIR/KafkaController.xcodeproj"
SCHEME="KafkaController"
CONFIGURATION="Release"
DERIVED_DATA_PATH="${DERIVED_DATA_PATH:-/tmp/KafkaControllerDerivedData}"
ARCHIVE_PATH="${ARCHIVE_PATH:-$ROOT_DIR/dist/KafkaController.xcarchive}"
EXPORT_DIR="${EXPORT_DIR:-$ROOT_DIR/dist/export}"
ZIP_PATH="${ZIP_PATH:-$ROOT_DIR/dist/KafkaController.zip}"
NOTARY_PROFILE="${NOTARY_PROFILE:-}"
APPLE_IDENTITY="${APPLE_IDENTITY:-}"

require_command() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "Missing required command: $1" >&2
        exit 1
    fi
}

require_command xcodebuild
require_command ditto
require_command xcrun

if [ -z "$APPLE_IDENTITY" ]; then
    echo "APPLE_IDENTITY is required." >&2
    echo "Example: Developer ID Application: Your Name (TEAMID)" >&2
    exit 1
fi

mkdir -p "$ROOT_DIR/dist"
rm -rf "$ARCHIVE_PATH" "$EXPORT_DIR" "$ZIP_PATH"

echo "==> Archiving app"
xcodebuild \
    -project "$PROJECT_PATH" \
    -scheme "$SCHEME" \
    -configuration "$CONFIGURATION" \
    -destination "platform=macOS" \
    -derivedDataPath "$DERIVED_DATA_PATH" \
    -archivePath "$ARCHIVE_PATH" \
    CODE_SIGN_STYLE=Manual \
    CODE_SIGN_IDENTITY="$APPLE_IDENTITY" \
    archive

APP_PATH="$ARCHIVE_PATH/Products/Applications/KafkaController.app"
if [ ! -d "$APP_PATH" ]; then
    echo "Archive finished, but app bundle was not found at: $APP_PATH" >&2
    exit 1
fi

echo "==> Exporting zip"
ditto -c -k --keepParent "$APP_PATH" "$ZIP_PATH"

if [ -n "$NOTARY_PROFILE" ]; then
    echo "==> Submitting zip for notarization"
    xcrun notarytool submit "$ZIP_PATH" \
        --keychain-profile "$NOTARY_PROFILE" \
        --wait

    echo "==> Stapling notarization ticket"
    xcrun stapler staple "$APP_PATH"
fi

echo "==> Done"
echo "Archive: $ARCHIVE_PATH"
echo "App:     $APP_PATH"
echo "Zip:     $ZIP_PATH"
