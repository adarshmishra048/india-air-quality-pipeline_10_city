from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from raw_storage import save_raw_response


class FakeResponse:

    content = b'{"meta": {}, "results": []}'


with TemporaryDirectory() as directory:

    with patch(
        "raw_storage.RAW_DIR",
        Path(directory),
    ):

        first_path = save_raw_response(
            FakeResponse(),
            12234778,
        )

        second_path = save_raw_response(
            FakeResponse(),
            12234778,
        )

        assert first_path.exists()
        assert second_path.exists()

        assert first_path != second_path

        assert first_path.read_bytes() == FakeResponse.content

        assert second_path.read_bytes() == FakeResponse.content

        print("Raw file creation: PASSED")
        print("Unique filenames: PASSED")
        print("Response preservation: PASSED")
        print("API requests made: 0")

print("\nRAW STORAGE TEST COMPLETED")
