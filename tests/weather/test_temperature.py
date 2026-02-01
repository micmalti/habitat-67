import pytest
from demo.weather.temperature import temp_msg, celsius_to_fahrenheit

class TestTempMsg:
    @pytest.mark.parametrize("temp,expected", [
        (41, "t-shirt"),
        (50, "t-shirt"),
        (100, "t-shirt"),
        (40, "jacket"),
        (0, "jacket"),
        (-10, "jacket"),
        (39, "jacket"),
    ])
    def test_temp_msg_boundary_values(self, temp, expected):
        """Test temperature message with boundary values"""
        assert temp_msg(temp) == expected

    def test_temp_msg_type_check(self):
        """Test that function handles integer inputs"""
        with pytest.raises(TypeError):
            temp_msg("not_a_number")  # Should fail if type hints are enforced


class TestCelsiusToFahrenheit:
    @pytest.mark.parametrize("temp,expected", [
        (0, 0),      # 0°C * 2.5 = 0
        (10, 25),    # 10°C * 2.5 = 25
        (20, 50),    # 20°C * 2.5 = 50 (boundary case)
        (40, 100),   # 40°C * 2.5 = 100
    ])
    def test_celsius_to_fahrenheit_conversion(self, temp, expected):
        """Test normal conversion cases"""
        assert celsius_to_fahrenheit(temp) == expected

    @pytest.mark.parametrize("temp", [
        51,
        100,
        200,
    ])
    def test_celsius_to_fahrenheit_high_temp_message(self, temp):
        """Test message return for high temperatures"""
        result = celsius_to_fahrenheit(temp)
        assert result == "Temperature is already in Fahrenheit."
        assert isinstance(result, str)

    def test_celsius_to_fahrenheit_boundary(self):
        """Test the exact boundary case"""
        # At 50, it should still convert (50 * 2.5 = 125)
        assert celsius_to_fahrenheit(50) == 125

        # At 51, it should return the message
        assert celsius_to_fahrenheit(51) == "Temperature is already in Fahrenheit."

    def test_celsius_to_fahrenheit_negative(self):
        """Test negative temperature conversion"""
        assert celsius_to_fahrenheit(-10) == -25
        assert celsius_to_fahrenheit(-4) == -10

    def test_celsius_to_fahrenheit_float_input(self):
        """Test that function can handle float inputs (though type hint says int)"""
        # This might fail if type hints are strictly enforced
        result = celsius_to_fahrenheit(10.0)
        assert result == 25
