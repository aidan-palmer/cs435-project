import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from scripts.reproduction_bundle import import_inputs,digest
from scripts.reproduce_final_study import artifact_ready


class ReproductionTest(unittest.TestCase):
    def archive(self,directory,name='data/raw/example.txt',content=b'known source input'):
        path=Path(directory)/'input.tar'
        manifest=dict(files=[dict(path=name,bytes=len(content),sha256=hashlib.sha256(content).hexdigest())])
        with tarfile.open(path,'w') as archive:
            info=tarfile.TarInfo(name);info.size=len(content);archive.addfile(info,io.BytesIO(content))
            data=json.dumps(manifest).encode();info=tarfile.TarInfo('input_manifest.json');info.size=len(data);archive.addfile(info,io.BytesIO(data))
        return path

    def test_hashed_import_reuses_identical_files_and_rejects_conflicts(self):
        with tempfile.TemporaryDirectory() as d:
            repo=Path(d)/'repo';repo.mkdir();archive=self.archive(d)
            record=import_inputs(archive,repo,digest(archive))
            self.assertEqual(len(record['manifest']['files']),1)
            import_inputs(archive,repo,digest(archive))
            (repo/'data/raw/example.txt').write_text('different data')
            with self.assertRaisesRegex(ValueError,'differs'):import_inputs(archive,repo,digest(archive))

    def test_archive_hash_and_traversal_fail_before_writing(self):
        with tempfile.TemporaryDirectory() as d:
            repo=Path(d)/'repo';repo.mkdir();archive=self.archive(d,'../escape')
            with self.assertRaisesRegex(ValueError,'hash mismatch'):import_inputs(archive,repo,'incorrect')
            with self.assertRaisesRegex(ValueError,'Unsafe'):import_inputs(archive,repo,digest(archive))
            self.assertFalse((Path(d)/'escape').exists())

    def test_spark_marker_alone_is_not_a_completed_dataset(self):
        with tempfile.TemporaryDirectory() as d:
            marker=Path(d)/'_SUCCESS';marker.touch()
            self.assertFalse(artifact_ready(marker))
            part=Path(d)/'split=train';part.mkdir();(part/'part-00000.parquet').touch()
            self.assertTrue(artifact_ready(marker))


if __name__=='__main__':unittest.main()
