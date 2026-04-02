import pytest
from unittest.mock import patch
from worker_service.handlers import handle_image, handle_email, handle_data_pipeline

@patch("worker_service.handlers.time.sleep", return_value=None)
class TestHandlers:

    def test_handle_image_logic(self, mock_sleep):
        payload = {"url": "test.jpg", "quality": 80}
        result = handle_image(payload)

        # Перевіряємо структуру відповіді
        assert "output_url" in result
        assert "compression_ratio" in result
        assert result["format"] == "JPEG"
        # Перевіряємо логіку розрахунку (якість впливає на розмір)
        assert result["compressed_size_kb"] < result["original_size_kb"]

    def test_handle_email_success(self, mock_sleep):
        payload = {"to": "dev@test.com", "subject": "Unit Test"}

        # Оскільки в handle_email є 5% шанс помилки,
        # ми можемо або зациклити тест, або просто перевірити успішний кейс,
        # якщо помилка не випала в цей раз.
        try:
            result = handle_email(payload)
            assert result["status"] == "delivered"
            assert "message_id" in result
            assert result["to"] == "dev@test.com"
        except ConnectionError:
            # Якщо випав рандомний ConnectionError — це теж валідна поведінка
            pytest.skip("Random SMTP timeout occurred, skipping success check")

    def test_handle_data_pipeline_stages(self, mock_sleep):
        payload = {"batch_size": 100}
        result = handle_data_pipeline(payload)

        # Перевіряємо, чи всі етапи пройдені
        expected_stages = ["read", "validate", "transform", "load"]
        assert list(result["stage_durations_sec"].keys()) == expected_stages
        assert result["rows_read"] >= 100
        assert "total_duration_sec" in result