"""La CLI refuse deux ressources de même clé dans un bundle, ce que le schéma JSON ne vérifie pas."""

from collections import Counter
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parents[2]


@pytest.mark.parametrize(
    "files", [["databricks.yml", "resources/*.yml"], ["consumption/databricks.yml", "consumption/genie.yml"]]
)
def test_resource_keys_are_unique(files):
    documents = [yaml.safe_load(path.read_text()) for pattern in files for path in ROOT.glob(pattern)]
    keys = Counter(key for doc in documents for group in doc.get("resources", {}).values() for key in group)
    assert keys and max(keys.values()) == 1, keys
