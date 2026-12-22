"""Exercise listing timeouts without starting Firefox or contacting Google."""

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, Mock

from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from google_jobs_scraper import parse_listing_page
from parse_data import get_raw_data

__all__ = ["ListingPageTests", "SavedListingTests"]


class ListingPageTests(IsolatedAsyncioTestCase):
    """Distinguish a missing listing from an unexpected page failure."""

    async def test_missing_listings(self) -> None:
        """Stop before locating jobs when the listing selector times out."""
        page = Mock()
        page.wait_for_selector = AsyncMock(
            side_effect=PlaywrightTimeoutError("no jobs")
        )

        await parse_listing_page(page)

        page.wait_for_selector.assert_awaited_once()
        page.locator.assert_not_called()

    async def test_unexpected_error(self) -> None:
        """Surface failures that would otherwise look like an empty result."""
        page = Mock()
        page.wait_for_selector = AsyncMock(side_effect=RuntimeError("page closed"))

        with self.assertRaisesRegex(RuntimeError, "page closed"):
            await parse_listing_page(page)


class SavedListingTests(TestCase):
    """Check that the parser loads saved listings on each supported interpreter."""

    def test_read_json(self) -> None:
        """Read a minimal dataset from a local file."""
        with TemporaryDirectory() as directory:
            source = Path(directory) / "listings.json"
            source.write_text('[{"title": "Engineer"}]', encoding="utf-8")
            self.assertEqual(get_raw_data(str(source)), [{"title": "Engineer"}])
