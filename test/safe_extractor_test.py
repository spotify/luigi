# -*- coding: utf-8 -*-
#
# Copyright 2012-2015 Spotify AB
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""
Safe Extractor Test
=============

Tests for the Safe Extractor class in luigi.safe_extractor module.
"""

import io
import os
import shutil
import tarfile
import tempfile
import unittest

from luigi.safe_extractor import SafeExtractor


class TestSafeExtract(unittest.TestCase):
    """
    Unit test class for testing the SafeExtractor module.
    """

    def setUp(self):
        """Set up a temporary directory for test files."""
        self.temp_dir = tempfile.mkdtemp()
        self.test_file_template = "test_file_{}.txt"
        self.tar_file_name = "test.tar"
        self.tar_file_name_with_traversal = f"traversal_{self.tar_file_name}"

    def tearDown(self):
        """Clean up the temporary directory after each test."""
        shutil.rmtree(self.temp_dir)

    def create_test_tar(self, tar_path, file_count=1, with_traversal=False):
        """
        Create a tar file containing test files.

        Args:
            tar_path (str): Path where the tar file will be created.
            file_count (int): Number of test files to include.
            with_traversal (bool): If True, creates a tar file with path traversal vulnerability.
        """
        # Default content for the test files
        file_contents = [f"This is {self.test_file_template.format(i)}" for i in range(file_count)]

        with tarfile.open(tar_path, "w") as tar:
            for i in range(file_count):
                file_name = self.test_file_template.format(i)
                file_path = os.path.join(self.temp_dir, file_name)

                # Write content to each test file
                with open(file_path, "w") as f:
                    f.write(file_contents[i])

                # If path traversal is enabled, create malicious paths
                archive_name = f"../../{file_name}" if with_traversal else file_name

                # Add the file to the tar archive
                tar.add(file_path, arcname=archive_name)

    def verify_extracted_files(self, file_count):
        """
        Verify that the correct files were extracted and their contents match expectations.

        Args:
            file_count (int): Number of files to verify.
        """
        for i in range(file_count):
            file_name = self.test_file_template.format(i)
            file_path = os.path.join(self.temp_dir, file_name)

            # Check if the file exists
            self.assertTrue(os.path.exists(file_path), f"File {file_name} does not exist.")

            # Check if the file content is correct
            with open(file_path, "r") as f:
                content = f.read()
                expected_content = f"This is {file_name}"
                self.assertEqual(content, expected_content, f"Content mismatch in {file_name}.")

    def test_safe_extract(self):
        """Test normal safe extraction of tar files."""
        tar_path = os.path.join(self.temp_dir, self.tar_file_name)

        # Create a tar file with 3 files
        self.create_test_tar(tar_path, file_count=3)

        # Initialize SafeExtractor and perform extraction
        extractor = SafeExtractor(self.temp_dir)
        extractor.safe_extract(tar_path)

        # Verify that all 3 files were extracted correctly
        self.verify_extracted_files(3)

    def test_safe_extract_with_traversal(self):
        """Test safe extraction for tar files with path traversal (should raise an error)."""
        tar_path = os.path.join(self.temp_dir, self.tar_file_name_with_traversal)

        # Create a tar file with a path traversal file
        self.create_test_tar(tar_path, file_count=1, with_traversal=True)

        # Initialize SafeExtractor and expect RuntimeError due to path traversal
        extractor = SafeExtractor(self.temp_dir)
        with self.assertRaises(RuntimeError):
            extractor.safe_extract(tar_path)

    def test_safe_extract_with_sibling_directory_sharing_prefix(self):
        """A member that escapes into a sibling directory whose name starts with the target's name is rejected."""
        out_dir = os.path.join(self.temp_dir, "out")
        os.makedirs(out_dir)
        tar_path = os.path.join(self.temp_dir, "sibling.tar")
        payload = os.path.join(self.temp_dir, "payload.txt")
        with open(payload, "w") as f:
            f.write("x")
        with tarfile.open(tar_path, "w") as tar:
            tar.add(payload, arcname="../out-evil/payload.txt")

        extractor = SafeExtractor(out_dir)
        with self.assertRaises(RuntimeError):
            extractor.safe_extract(tar_path)
        self.assertFalse(os.path.exists(os.path.join(self.temp_dir, "out-evil")))

    def _make_link_tar(self, tar_path, members):
        with tarfile.open(tar_path, "w") as tar:
            for member in members:
                data = member.pop("data", None)
                info = tarfile.TarInfo(member.pop("name"))
                for key, value in member.items():
                    setattr(info, key, value)
                if data is not None:
                    info.size = len(data)
                    tar.addfile(info, io.BytesIO(data))
                else:
                    tar.addfile(info)

    def test_safe_extract_with_symlink_escape(self):
        """A symlink member pointing outside, plus a file through it, is rejected."""
        out_dir = os.path.join(self.temp_dir, "out")
        evil_dir = os.path.join(self.temp_dir, "evil")
        os.makedirs(out_dir)
        os.makedirs(evil_dir)
        tar_path = os.path.join(self.temp_dir, "symlink.tar")
        self._make_link_tar(
            tar_path,
            [
                {"name": "link", "type": tarfile.SYMTYPE, "linkname": evil_dir},
                {"name": "link/payload.txt", "data": b"pwned\n"},
            ],
        )

        with self.assertRaises(RuntimeError):
            SafeExtractor(out_dir).safe_extract(tar_path)
        self.assertFalse(os.path.exists(os.path.join(evil_dir, "payload.txt")))

    def test_safe_extract_with_relative_symlink_escape(self):
        """A relative symlink target escaping the directory is rejected."""
        out_dir = os.path.join(self.temp_dir, "out")
        os.makedirs(out_dir)
        tar_path = os.path.join(self.temp_dir, "rel-symlink.tar")
        self._make_link_tar(
            tar_path,
            [{"name": "sub/link", "type": tarfile.SYMTYPE, "linkname": "../../evil"}],
        )

        with self.assertRaises(RuntimeError):
            SafeExtractor(out_dir).safe_extract(tar_path)

    def test_safe_extract_with_hardlink_escape(self):
        """A hardlink member pointing at a file outside is rejected."""
        out_dir = os.path.join(self.temp_dir, "out")
        os.makedirs(out_dir)
        secret = os.path.join(self.temp_dir, "secret.txt")
        with open(secret, "w") as f:
            f.write("secret")
        tar_path = os.path.join(self.temp_dir, "hardlink.tar")
        self._make_link_tar(
            tar_path,
            [{"name": "hard", "type": tarfile.LNKTYPE, "linkname": secret}],
        )

        with self.assertRaises(RuntimeError):
            SafeExtractor(out_dir).safe_extract(tar_path)
        self.assertFalse(os.path.exists(os.path.join(out_dir, "hard")))

    def test_safe_extract_with_internal_links(self):
        """Symlinks and hardlinks that stay inside the directory still extract."""
        out_dir = os.path.join(self.temp_dir, "out")
        os.makedirs(out_dir)
        tar_path = os.path.join(self.temp_dir, "internal.tar")
        self._make_link_tar(
            tar_path,
            [
                {"name": "real.txt", "data": b"hello\n"},
                {"name": "sym", "type": tarfile.SYMTYPE, "linkname": "real.txt"},
                {"name": "hard", "type": tarfile.LNKTYPE, "linkname": "real.txt"},
            ],
        )

        SafeExtractor(out_dir).safe_extract(tar_path)
        for name in ("real.txt", "sym", "hard"):
            with open(os.path.join(out_dir, name)) as f:
                self.assertEqual(f.read(), "hello\n")

    def test_safe_extract_through_preexisting_symlink(self):
        """A member routed through a pre-existing symlink to outside is rejected."""
        out_dir = os.path.join(self.temp_dir, "out")
        evil_dir = os.path.join(self.temp_dir, "evil")
        os.makedirs(out_dir)
        os.makedirs(evil_dir)
        os.symlink(evil_dir, os.path.join(out_dir, "link"))
        tar_path = os.path.join(self.temp_dir, "preexisting.tar")
        self._make_link_tar(tar_path, [{"name": "link/payload.txt", "data": b"pwned\n"}])

        with self.assertRaises(RuntimeError):
            SafeExtractor(out_dir).safe_extract(tar_path)
        self.assertFalse(os.path.exists(os.path.join(evil_dir, "payload.txt")))


if __name__ == "__main__":
    unittest.main()
