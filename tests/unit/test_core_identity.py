import unittest

from src.m3m3.core.identity import abbreviate_address, canonical_chain, token_label
from src.m3m3.core.models import TokenIdentity


class CoreIdentityTests(unittest.TestCase):
    def test_chain_aliases_are_canonical(self):
        self.assertEqual(canonical_chain("Solana"), "sol")
        self.assertEqual(canonical_chain("eth"), "ethereum")
        self.assertEqual(canonical_chain("RobinHood"), "robinhood")

    def test_address_abbreviation_preserves_evm_prefix(self):
        address = "0x" + "a" * 38
        self.assertEqual(abbreviate_address(address), "0xaa...aaaa")

    def test_token_label_uses_contract_identity(self):
        token = TokenIdentity("solana", "A" * 32, symbol="RUSS")
        self.assertEqual(token.label(), "RUSS AAAA...AAAA")
        self.assertEqual(token.canonical().chain, "sol")


if __name__ == "__main__":
    unittest.main()
