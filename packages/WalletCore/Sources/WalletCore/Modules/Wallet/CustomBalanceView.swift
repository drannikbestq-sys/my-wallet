import Combine
import MarketKit
import RxSwift
import SwiftUI

class CustomBalanceViewModel: ObservableObject {
    let account: Account
    private let walletManager = Core.shared.walletManager
    private let customBalanceManager = Core.shared.customBalanceManager
    private let disposeBag = DisposeBag()
    private var cancellables = Set<AnyCancellable>()

    @Published var searchText: String = ""
    @Published private(set) var wallets: [Wallet] = []
    @Published private(set) var hasOverrides: Bool = false

    init(account: Account) {
        self.account = account
        syncWallets()

        subscribe(disposeBag, walletManager.activeWalletDataUpdatedObservable) { [weak self] walletData in
            guard walletData.account == self?.account else {
                return
            }
            DispatchQueue.main.async {
                self?.syncWallets()
            }
        }

        Publishers.Merge(
            customBalanceManager.walletUpdatedPublisher.map { _ in () },
            customBalanceManager.allClearedPublisher.map { _ in () }
        )
        .receive(on: DispatchQueue.main)
        .sink { [weak self] in
            self?.syncOverrideState()
        }
        .store(in: &cancellables)
    }

    private func syncWallets() {
        wallets = walletManager.activeWallets.filter { $0.account == account }
        syncOverrideState()
    }

    private func syncOverrideState() {
        hasOverrides = customBalanceManager.hasOverrides(for: account)
        objectWillChange.send()
    }

    var filteredWallets: [Wallet] {
        let query = searchText.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        guard !query.isEmpty else {
            return wallets
        }
        return wallets.filter { wallet in
            wallet.coin.code.lowercased().contains(query) ||
                wallet.coin.name.lowercased().contains(query) ||
                (wallet.badge?.lowercased().contains(query) ?? false)
        }
    }

    func customBalance(for wallet: Wallet) -> Decimal? {
        customBalanceManager.balance(for: wallet)
    }

    func formattedCustomBalance(for wallet: Wallet) -> String? {
        guard let value = customBalanceManager.balance(for: wallet) else {
            return nil
        }
        return NSDecimalNumber(decimal: value).stringValue
    }

    func set(balanceText: String, for wallet: Wallet) {
        let normalized = balanceText
            .trimmingCharacters(in: .whitespacesAndNewlines)
            .replacingOccurrences(of: ",", with: ".")

        if normalized.isEmpty {
            customBalanceManager.set(balance: nil, for: wallet)
            return
        }

        guard let value = Decimal(string: normalized, locale: Locale(identifier: "en_US_POSIX")), value >= 0 else {
            return
        }

        customBalanceManager.set(balance: value, for: wallet)
    }

    func reset(wallet: Wallet) {
        customBalanceManager.set(balance: nil, for: wallet)
    }

    func resetAll() {
        customBalanceManager.clearAll(for: account)
    }
}

struct CustomBalanceView: View {
    @StateObject private var viewModel: CustomBalanceViewModel
    @Binding var isPresented: Bool

    @State private var editingWallet: Wallet?
    @State private var inputText: String = ""

    init(account: Account, isPresented: Binding<Bool>) {
        _viewModel = .init(wrappedValue: CustomBalanceViewModel(account: account))
        _isPresented = isPresented
    }

    var body: some View {
        ThemeNavigationStack {
            ThemeView(style: .list) {
                ThemeList(bottomSpacing: .margin16) {
                    if viewModel.filteredWallets.isEmpty {
                        PlaceholderViewNew(icon: "wallet_in", subtitle: "balance.no_tokens".localized) {
                            ThemeButton(text: "manage_wallets.title".localized, mode: .transparent, size: .small) {
                                openManageWallets()
                            }
                        }
                        .listRowBackground(Color.clear)
                        .listRowInsets(EdgeInsets())
                        .listRowSeparator(.hidden)
                    } else {
                        ListForEach(viewModel.filteredWallets) { wallet in
                            Cell(
                                left: {
                                    CoinIconView(coin: wallet.coin)
                                },
                                middle: {
                                    MultiText(
                                        title: wallet.coin.code,
                                        badge: wallet.badge,
                                        subtitle: wallet.coin.name
                                    )
                                },
                                right: {
                                    if let custom = viewModel.formattedCustomBalance(for: wallet) {
                                        RightMultiText(
                                            title: ComponentText(text: custom, colorStyle: .yellow),
                                            subtitle: ComponentText(text: "custom", colorStyle: .secondary)
                                        )
                                    } else {
                                        Image("pen").icon(size: .iconSize20, colorStyle: .secondary)
                                    }
                                },
                                action: {
                                    editingWallet = wallet
                                    inputText = viewModel.formattedCustomBalance(for: wallet) ?? ""
                                }
                            )
                        }

                        VStack {
                            ThemeButton(text: "manage_wallets.title".localized, icon: "plus", spinner: false, style: .secondary, mode: .solid, size: .small) {
                                openManageWallets()
                            }
                        }
                        .frame(maxWidth: .infinity)
                        .listRowBackground(Color.clear)
                        .listRowInsets(EdgeInsets())
                        .listRowSeparator(.hidden)
                        .padding(.horizontal, .margin16)
                        .padding(.top, .margin16)
                    }
                }
            }
            .navigationTitle("Custom Balance")
            .searchBar(text: $viewModel.searchText, prompt: "placeholder.search".localized)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button(action: {
                        isPresented = false
                    }) {
                        Image("close")
                    }
                }

                if viewModel.hasOverrides {
                    ToolbarItem(placement: .primaryAction) {
                        Button("Reset All") {
                            viewModel.resetAll()
                        }
                    }
                }
            }
            .alert(
                editingWallet.map { "\($0.coin.code) (\($0.coin.name))" } ?? "Custom Balance",
                isPresented: Binding(
                    get: { editingWallet != nil },
                    set: { if !$0 { editingWallet = nil } }
                )
            ) {
                TextField("0.0", text: $inputText)
                    .keyboardType(.decimalPad)

                Button("Apply") {
                    if let wallet = editingWallet {
                        viewModel.set(balanceText: inputText, for: wallet)
                    }
                    editingWallet = nil
                }

                if let wallet = editingWallet, viewModel.customBalance(for: wallet) != nil {
                    Button("Reset", role: .destructive) {
                        viewModel.reset(wallet: wallet)
                        editingWallet = nil
                    }
                }

                Button("button.cancel".localized, role: .cancel) {
                    editingWallet = nil
                }
            } message: {
                Text("Enter any balance amount for this coin")
            }
        }
    }

    private func openManageWallets() {
        Coordinator.shared.present { isPresented in
            ManageWalletsView(account: viewModel.account, isPresented: isPresented).ignoresSafeArea()
        }
    }
}
