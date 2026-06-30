# macOS Distribution

This project already builds a working local `.app`, but public distribution requires a different signing path than local development.

## Build a local app for personal use

If you only need a local `.app` for running and testing on your own machine, use:

```bash
chmod +x ./scripts/build-local-app.sh
./scripts/build-local-app.sh
```

Outputs:

- `dist/KafkaController.app`
- `dist/KafkaController-local.zip`

This path uses the normal local Xcode signing flow and does not require a `Developer ID Application` certificate or notarization.

## Requirements

- A `Developer ID Application` certificate installed in Keychain with its private key
- A notarization profile configured for `notarytool`
- Xcode command line tools

## Current project state

- Bundle identifier: `cn.fatcarter.KafkaController`
- Team identifier: `NQX7QQQY7W`
- Hardened runtime: enabled
- Entitlements: app sandbox + outbound network client

## Configure notarization credentials

Create a keychain profile once:

```bash
xcrun notarytool store-credentials "AC_PASSWORD" \
  --apple-id "<apple-id>" \
  --team-id "NQX7QQQY7W" \
  --password "<app-specific-password>"
```

## Build a distributable package

```bash
APPLE_IDENTITY="Developer ID Application: Your Name (TEAMID)" \
NOTARY_PROFILE="AC_PASSWORD" \
./scripts/build-distributable.sh
```

Outputs:

- `dist/KafkaController.xcarchive`
- `dist/KafkaController.zip`

If `NOTARY_PROFILE` is set, the script also submits the zip for notarization and staples the ticket back onto the app inside the archive.

## Current blocker on this machine

The current environment can build a local Release `.app`, but it cannot produce a distributable archive yet because the required signing identity is not available to `xcodebuild`.

Typical fixes:

- Install the `Developer ID Application` certificate into the login keychain
- Ensure the private key is present
- If you only have development certificates, archive/export for public distribution will still fail

## Verify locally

```bash
codesign -d --verbose=4 dist/KafkaController.xcarchive/Products/Applications/KafkaController.app
xcrun stapler validate dist/KafkaController.xcarchive/Products/Applications/KafkaController.app
spctl -a -t exec -vv dist/KafkaController.xcarchive/Products/Applications/KafkaController.app
```

## 本地数据存储

Kafka 连接配置使用 SwiftData 持久化保存。应用现在固定使用自身 `Application Support/KafkaController/KafkaController.store` 作为数据文件，避免开发运行、沙盒运行、本地 `.app` 包运行时读写不同的默认 `default.store` 文件。

沙盒版本的数据路径：

```bash
~/Library/Containers/cn.fatcarter.KafkaController/Data/Library/Application Support/KafkaController/KafkaController.store
```

首次启动新版本时，如果沙盒 `Application Support/default.store` 中存在旧版 Kafka 配置库，应用会自动复制同名 `-wal`、`-shm` 辅助文件到新的固定目录。迁移只在新库不存在时执行，不会覆盖已有的新库。
