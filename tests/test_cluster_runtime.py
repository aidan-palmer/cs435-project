import json
import unittest
from unittest.mock import MagicMock, patch

from scripts.runtime_evidence import save_runtime


class ClusterRuntimeTest(unittest.TestCase):
    def test_absolute_yarn_runtime_uses_configured_filesystem_and_records_application(self):
        spark = MagicMock()
        spark.sparkContext.master = 'yarn'
        spark.sparkContext.applicationId = 'application_teammate_42'
        spark.sparkContext.defaultParallelism = 4
        spark.version = '4.1.1'
        spark.conf.get.return_value = '16'
        target = spark._jvm.org.apache.hadoop.fs.Path.return_value
        filesystem = target.getFileSystem.return_value
        filesystem.exists.return_value = False
        with patch('scripts.runtime_evidence.subprocess.check_output', return_value='revision\n'), patch('scripts.runtime_evidence.platform.platform', return_value='test-platform'):
            save_runtime('/user/teammate/hourly-runtime.json', {'processing_seconds': 1.}, {}, spark)
        spark._jvm.org.apache.hadoop.fs.Path.assert_called_once_with('/user/teammate/hourly-runtime.json')
        content = filesystem.create.return_value.write.call_args.args[0]
        record = json.loads(content.decode())
        self.assertEqual(record['environment']['application_id'], 'application_teammate_42')
        self.assertEqual(record['environment']['master'], 'yarn')
        filesystem.create.return_value.close.assert_called_once()


if __name__ == '__main__':
    unittest.main()
