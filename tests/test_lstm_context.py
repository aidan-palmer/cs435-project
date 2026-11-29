from datetime import datetime
from pathlib import Path
import tempfile
import unittest

import numpy as np

from scripts.lstm_context import fit_context,attach_context,calendar_values,stack_inputs


class ContextTest(unittest.TestCase):
    def test_normalization_and_vocabulary_use_training_buildings_only(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'metadata.csv'
            path.write_text('bldg_id,upgrade,in.sqft,in.heating_fuel,out.electricity.total.energy_consumption\n1,0,1000,Gas,9999\n2,0,2000,Gas,8888\n3,0,9000,Electricity,7777\n')
            context=fit_context(path,['1','2'])
            self.assertEqual(context['floor_area_mean'],1500)
            self.assertEqual(context['floor_area_std'],500)
            self.assertEqual(context['fuel_vocabulary'],['Gas'])
            self.assertEqual(context['static_by_building']['3'],[15.,0.,1.])
            self.assertNotIn('out.electricity.total.energy_consumption',context['fields'])

    def test_calendar_and_housing_do_not_depend_on_future_demand(self):
        context=dict(static_by_building={'1':[.5,1.,0.]})
        row=dict(building_id='1',forecast_issued_at=datetime(2018,11,7,23),targets=[1]*24)
        first=attach_context(np.zeros((168,2)),row,context)
        row['targets']=[999]*24
        second=attach_context(np.zeros((168,2)),row,context)
        np.testing.assert_array_equal(first['target_calendar'],second['target_calendar'])
        self.assertEqual(first['target_calendar'].shape,(24,6))
        self.assertAlmostEqual(first['target_calendar'][0,0],0.,places=6)
        self.assertAlmostEqual(first['target_calendar'][0,1],1.,places=6)
        self.assertEqual(stack_inputs([first,second])['history'].shape,(2,168,2))

    def test_missing_household_is_rejected(self):
        with self.assertRaisesRegex(ValueError,'Missing housing'):
            attach_context(np.zeros((168,2)),dict(building_id='missing'),dict(static_by_building={}))


if __name__=='__main__':unittest.main()
