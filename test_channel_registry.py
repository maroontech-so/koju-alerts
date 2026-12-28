"""Offline tests for Telegram source channel configuration."""
import unittest
from channel_registry import channel_metadata, message_url, normalize_channel_ref, parse_channel_refs

class FakeEntity:
    id = 4480163892
    username = "GoldVIPGroupYY"

class TestChannelRegistry(unittest.TestCase):
    def test_normalizes_handles_and_links(self):
        self.assertEqual(normalize_channel_ref("@GoldVIPGroupYY"), "goldvipgroupyy")
        self.assertEqual(normalize_channel_ref("https://t.me/GoldVIPGroupYY"), "goldvipgroupyy")
    def test_private_channel_link_becomes_peer_id(self):
        self.assertEqual(normalize_channel_ref("https://t.me/c/123456789/42"), "-100123456789")
    def test_deduplicates_without_reordering(self):
        self.assertEqual(parse_channel_refs("@A,a,https://t.me/B,@b"), ("a", "b"))
    def test_legacy_fallback(self):
        self.assertEqual(parse_channel_refs("", "kojoforextrades"), ("kojoforextrades",))
    def test_test_source_and_public_url(self):
        info = channel_metadata(FakeEntity(), "@goldvipgroupyy", {"goldvipgroupyy"})
        self.assertTrue(info["is_test"])
        self.assertEqual(info["id"], 4480163892)
        self.assertEqual(message_url(info, 99), "https://t.me/GoldVIPGroupYY/99")
    def test_private_source_url(self):
        class PrivateEntity:
            id = 123456789
            username = None
        info = channel_metadata(PrivateEntity(), "-100123456789", ())
        self.assertEqual(message_url(info, 7), "https://t.me/c/123456789/7")

if __name__ == "__main__":
    unittest.main()
