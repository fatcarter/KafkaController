import Combine
import Foundation
import SwiftUI

enum AppLanguage: String, CaseIterable {
    case english = "en"
    case simplifiedChinese = "zh-Hans"

    var locale: Locale {
        Locale(identifier: rawValue)
    }

    static func resolve(from preferredLanguages: [String]) -> AppLanguage {
        guard let first = preferredLanguages.first else {
            return .english
        }

        let normalized = first.lowercased()
        if normalized.hasPrefix("zh") {
            return .simplifiedChinese
        }

        if normalized.hasPrefix("en") {
            return .english
        }

        return .english
    }
}

final class LanguageManager: ObservableObject {
    static let shared = LanguageManager()

    @Published private(set) var language: AppLanguage

    var locale: Locale {
        language.locale
    }

    private init() {
        language = AppLanguage.resolve(from: Locale.preferredLanguages)
        NotificationCenter.default.addObserver(
            self,
            selector: #selector(systemLanguageChanged),
            name: NSLocale.currentLocaleDidChangeNotification,
            object: nil
        )
    }

    deinit {
        NotificationCenter.default.removeObserver(self)
    }

    func string(_ key: String, _ arguments: CVarArg...) -> String {
        let format = bundle.localizedString(forKey: key, value: key, table: "Localizable")
        guard !arguments.isEmpty else {
            return format
        }

        return String(format: format, locale: locale, arguments: arguments)
    }

    @objc
    private func systemLanguageChanged() {
        let resolved = AppLanguage.resolve(from: Locale.preferredLanguages)
        guard resolved != language else { return }
        language = resolved
    }

    private var bundle: Bundle {
        guard let path = Bundle.main.path(forResource: language.rawValue, ofType: "lproj"),
              let bundle = Bundle(path: path) else {
            return .main
        }

        return bundle
    }
}
