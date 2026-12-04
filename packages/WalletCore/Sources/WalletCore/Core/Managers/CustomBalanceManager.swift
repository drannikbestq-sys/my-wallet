import Combine
import Foundation

public class CustomBalanceManager {
    private let keyOverrides = "custom-balance-overrides-v1"
    private let userDefaultsStorage: UserDefaultsStorage
    private let queue = DispatchQueue(label: "\(AppConfig.label).custom-balance-manager", qos: .userInitiated)

    private var overrides: [String: String] = [:]

    public let walletUpdatedPublisher = PassthroughSubject<Wallet, Never>()
    public let allClearedPublisher = PassthroughSubject<Account, Never>()

    public init(userDefaultsStorage: UserDefaultsStorage) {
        self.userDefaultsStorage = userDefaultsStorage

        if let data: Data = userDefaultsStorage.value(for: keyOverrides),
           let decoded = try? JSONDecoder().decode([String: String].self, from: data)
        {
            overrides = decoded
        }
    }

    private func storageKey(for wallet: Wallet) -> String {
        "\(wallet.account.id)|\(wallet.id)"
    }

    private func persist() {
        if let data = try? JSONEncoder().encode(overrides) {
            userDefaultsStorage.set(value: data, for: keyOverrides)
        }
    }
}

public extension CustomBalanceManager {
    func balance(for wallet: Wallet) -> Decimal? {
        queue.sync {
            guard let raw = overrides[storageKey(for: wallet)] else {
                return nil
            }
            return Decimal(string: raw, locale: Locale(identifier: "en_US_POSIX"))
        }
    }

    func set(balance: Decimal?, for wallet: Wallet) {
        let key = storageKey(for: wallet)
        queue.sync {
            if let balance {
                overrides[key] = NSDecimalNumber(decimal: balance).stringValue
            } else {
                overrides.removeValue(forKey: key)
            }
            persist()
        }
        walletUpdatedPublisher.send(wallet)
    }

    func clearAll(for account: Account) {
        let prefix = "\(account.id)|"
        queue.sync {
            overrides = overrides.filter { !$0.key.hasPrefix(prefix) }
            persist()
        }
        allClearedPublisher.send(account)
    }

    func hasOverrides(for account: Account) -> Bool {
        let prefix = "\(account.id)|"
        return queue.sync {
            overrides.keys.contains { $0.hasPrefix(prefix) }
        }
    }
}
