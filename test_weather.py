"""Offline tests for the actual nested Airflow validation function."""
import ast
import math
import unittest
from datetime import datetime
from pathlib import Path

source = Path(__file__).parent / "airflow" / "orchestrator.py"
tree = ast.parse(source.read_text(encoding="utf-8"))
node = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)
            and n.name == "validate_weather_data_task")
node.decorator_list = []
scope = {"datetime": datetime, "math": math}
exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), scope)
validate = scope[node.name]


class WeatherTests(unittest.TestCase):
    def setUp(self):
        self.payload = {
            "location": {"name": " Chennai ", "localtime": "2024-10-11 12:00"},
            "current": {"temp_c": 30, "humidity": 70, "wind_kph": 15},
        }

    def test_sample(self):
        row = validate(self.payload)
        self.assertEqual(row["location_name"], "Chennai")
        self.assertEqual(row["observed_at"], "2024-10-11 12:00:00")
        self.assertEqual(row["temperature"], 30)

    def test_observation_time(self):
        self.payload["current"]["last_updated"] = "2024-10-11 11:45"
        self.assertEqual(validate(self.payload)["observed_at"], "2024-10-11 11:45:00")

    def test_ranges(self):
        for key, value in [("humidity", 101), ("wind_kph", -1), ("cloud", -1),
                           ("temp_c", float("nan"))]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate({**self.payload, "current": {**self.payload["current"], key: value}})

    def test_missing(self):
        with self.assertRaises(ValueError):
            validate({})


if __name__ == "__main__":
    unittest.main()
