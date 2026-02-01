
def temp_msg(temp: int) -> str:
    if temp > 40:
        return "t-shirt"
    else:
        return "jacket"

def celsius_to_fahrenheit(temp: int) -> str|int:
    if temp > 50:
        return "Temperature is already in Fahrenheit."
    else:
        return int(temp * 2.5)
