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
OUTPUT_APP_PATH="${OUTPUT_APP_PATH:-$ROOT_DIR/dist/$APP_NAME}"
ZIP_PATH="${ZIP_PATH:-$ROOT_DIR/dist/KafkaController-local.zip}"

require_command() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "Missing required command: $1" >&2
        exit 1
    fi
}

require_command xcodebuild
require_command ditto

mkdir -p "$ROOT_DIR/dist"
rm -rf "$OUTPUT_APP_PATH" "$ZIP_PATH"

echo "==> Building local app"
xcodebuild \
    -project "$PROJECT_PATH" \
    -scheme "$SCHEME" \
    -configuration "$CONFIGURATION" \
    -destination "platform=macOS" \
    -derivedDataPath "$DERIVED_DATA_PATH" \
    build

if [ ! -d "$APP_PATH" ]; then
    echo "Build finished, but app bundle was not found at: $APP_PATH" >&2
    exit 1
fi

echo "==> Copying app bundle"
cp -R "$APP_PATH" "$OUTPUT_APP_PATH"

echo "==> Creating local zip"
ditto -c -k --keepParent "$OUTPUT_APP_PATH" "$ZIP_PATH"

echo "==> Done"
echo "App: $OUTPUT_APP_PATH"
echo "Zip: $ZIP_PATH"
