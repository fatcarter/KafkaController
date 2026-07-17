# macOS 分发说明

项目支持本机安装包和公开分发包两种构建方式。本机安装使用 Xcode 开发签名；公开分发需要 Developer ID 签名与 Apple 公证。

当前仓库内置的 librdkafka、OpenSSL、lz4 和 zstd 动态库均为 `arm64`，源码构建及分发包仅支持 Apple Silicon Mac。

## 构建并安装本机应用

执行：

```bash
chmod +x ./scripts/build-local-app.sh
./scripts/build-local-app.sh
```

脚本默认完成以下操作：

- 构建 Release 版本并校验 Bundle ID、Team ID、代码签名和 App Sandbox 权限。
- 安全替换 `/Applications/KafkaController.app`，不删除或修改用户容器中的配置数据。
- 如果安装前应用正在运行，先正常退出，安装成功后自动重新打开。
- 生成 `dist/KafkaController-local.zip` 本地分发压缩包。
- 安装失败时恢复原应用；脚本不会自动使用 `sudo`。

如需安装到其他位置，优先使用 `INSTALL_APP_PATH`：

```bash
INSTALL_APP_PATH="$HOME/Applications/KafkaController.app" \
./scripts/build-local-app.sh
```

旧版 `OUTPUT_APP_PATH` 仍可用于指定安装路径；同时设置两个变量时，以 `INSTALL_APP_PATH` 为准。`ZIP_PATH` 可单独覆盖压缩包输出位置。

## Kafka 配置持久化与旧数据迁移

Kafka 连接配置固定保存在应用沙盒内：

```text
~/Library/Containers/cn.fatcarter.KafkaController/Data/Library/Application Support/KafkaController/KafkaController.store
```

本地安装脚本只替换 `.app`，不会清理上述用户数据。新版本首次启动时会检查同一沙盒 `Application Support/default.store` 中的旧版配置，并按完整连接配置执行一次性合并：

- 完全相同的配置只保留一条。
- 内容不同的配置全部保留，不覆盖新库现有记录。
- 新库仅包含未修改的出厂默认配置且旧库非空时，移除默认占位后导入旧配置。
- 导入记录保留原创建时间和更新时间。
- 迁移成功后写入完成标记，用户后续编辑或删除配置时旧记录不会重新出现。
- 迁移失败不阻断启动、不写完成标记，旧库不会被删除，下次启动会自动重试。
- 应用不会读取沙盒外 `~/Library/Application Support/default.store` 等全局同名文件。

## 公开分发要求

- 钥匙串中安装包含私钥的 `Developer ID Application` 证书。
- 为 `notarytool` 配置公证凭据。
- 安装 Xcode 命令行工具。

当前工程配置：

- Bundle ID：`cn.fatcarter.KafkaController`
- Team ID：`NQX7QQQY7W`
- Hardened Runtime：已启用
- Entitlements：App Sandbox、出站网络访问

首次配置公证凭据：

```bash
xcrun notarytool store-credentials "AC_PASSWORD" \
  --apple-id "<apple-id>" \
  --team-id "NQX7QQQY7W" \
  --password "<app-specific-password>"
```

构建公开分发包：

```bash
APPLE_IDENTITY="Developer ID Application: Your Name (TEAMID)" \
NOTARY_PROFILE="AC_PASSWORD" \
./scripts/build-distributable.sh
```

输出：

- `dist/KafkaController.xcarchive`
- `dist/KafkaController.zip`

设置 `NOTARY_PROFILE` 后，脚本会提交压缩包进行公证，并将公证票据装订到归档中的应用。

## 本地验证公开分发包

```bash
codesign -d --verbose=4 dist/KafkaController.xcarchive/Products/Applications/KafkaController.app
xcrun stapler validate dist/KafkaController.xcarchive/Products/Applications/KafkaController.app
spctl -a -t exec -vv dist/KafkaController.xcarchive/Products/Applications/KafkaController.app
```

如果公开分发构建失败并提示缺少签名身份，请确认登录钥匙串中已安装 `Developer ID Application` 证书及其私钥。仅有开发证书无法完成公开分发签名。
