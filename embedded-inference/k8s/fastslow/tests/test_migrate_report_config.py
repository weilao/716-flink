import sys
import unittest
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from migrate_report_config import migrate


class LegacyReportMigrationTest(unittest.TestCase):
    def test_preserves_all_original_fields_and_rejects_generation_overrides(self):
        additions={"photoDirectory":"media","photoMaxEdge":448}
        for explicit in (False,True):
            with self.subTest(explicitPhotoInput=explicit):
                old={"inferenceBackend":"vllm","samplingMode":"greedy"}
                if explicit:
                    old["vllmPhotoInput"]=False
                new=migrate(old,additions)
                self.assertEqual({k:new[k] for k in old},old)
                self.assertEqual("vllmPhotoInput" in new,explicit)
                for extra in ({"vllmPhotoInput":False},{"samplingMode":"sample"},{"modelSha256":"changed"}):
                    with self.assertRaises(ValueError):
                        migrate(old,{**additions,**extra})


if __name__=="__main__":
    unittest.main()
