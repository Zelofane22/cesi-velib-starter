import unittest
from unittest.mock import Mock

import requests

from scripts.velib_producer import poll_once


class VelibProducerTests(unittest.TestCase):
    def setUp(self):
        self.producer = Mock()
        self.session = Mock()

    def test_publishes_station_with_utc_collected_at_and_station_key(self):
        response = Mock()
        response.json.return_value = {
            "data": {"stations": [{"station_id": "123", "num_bikes_available": 4}]}
        }
        self.session.get.return_value = response
        self.producer.send.return_value.get.return_value = None

        self.assertTrue(poll_once(self.producer, self.session, "velib-stations"))

        self.session.get.assert_called_once()
        self.producer.send.assert_called_once()
        args, kwargs = self.producer.send.call_args
        self.assertEqual(args[0], "velib-stations")
        self.assertEqual(kwargs["key"], "123")
        self.assertEqual(kwargs["value"]["station_id"], "123")
        self.assertEqual(kwargs["value"]["num_bikes_available"], 4)
        self.assertRegex(
            kwargs["value"]["collected_at"],
            r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$",
        )

    def test_http_error_is_reported_without_publishing(self):
        response = Mock()
        response.raise_for_status.side_effect = requests.HTTPError("503")
        self.session.get.return_value = response

        self.assertFalse(poll_once(self.producer, self.session, "velib-stations"))
        self.producer.send.assert_not_called()

    def test_network_error_is_reported_without_publishing(self):
        self.session.get.side_effect = requests.ConnectionError("offline")

        self.assertFalse(poll_once(self.producer, self.session, "velib-stations"))
        self.producer.send.assert_not_called()

    def test_invalid_json_is_reported_without_publishing(self):
        response = Mock()
        response.json.side_effect = requests.exceptions.JSONDecodeError(
            "invalid", "not-json", 0
        )
        self.session.get.return_value = response

        self.assertFalse(poll_once(self.producer, self.session, "velib-stations"))
        self.producer.send.assert_not_called()


if __name__ == "__main__":
    unittest.main()
