
import os
import sys
import time
import random
import pyautogui

pyautogui.FAILSAFE = True
pyautogui.PAUSE = 0.02

def think():
    chance = random.random()

    if chance < 0.025:
        time.sleep(random.uniform(3.0, 6.0))
    elif chance < 0.09:
        time.sleep(random.uniform(1.2, 2.8))
    elif chance < 0.25:
        time.sleep(random.uniform(0.4, 1.1))

def character_delay(char, speed):
    if char in ".,;:":
        return random.uniform(0.18, 0.55)
    elif char in "()[]{}":
        return random.uniform(0.12, 0.38)
    elif char in "=+-*/<>!":
        return random.uniform(0.14, 0.42)
    elif char in " \t":
        return random.uniform(0.06, 0.22)

    return random.uniform(speed * 0.45, speed * 2.2)

def type_character(char, speed):
    pyautogui.write(char, interval=0)
    time.sleep(character_delay(char, speed))

    if random.random() < 0.018:
        time.sleep(random.uniform(0.4, 1.5))

def type_line(line, speed):
    burst = False

    for char in line:
        if random.random() < 0.04:
            burst = not burst

        multiplier = (
            random.uniform(0.35, 0.7)
            if burst
            else random.uniform(0.9, 1.5)
        )

        pyautogui.write(char, interval=0)

        time.sleep(
            character_delay(char, speed) * multiplier
        )

        if random.random() < 0.025:
            think()

def prepare_line(line):
    leading = line[:len(line) - len(line.lstrip(" \t"))]
    content = line[len(leading):]

    return leading.expandtabs(4) + content

def type_code(filename, speed=0.16):
    filename = os.path.abspath(filename)

    if not os.path.isfile(filename):
        print("File not found:", filename)
        return

    if not filename.lower().endswith(".py"):
        print("Please provide a Python file.")
        return

    with open(filename, "r", encoding="utf-8", newline="") as file:
        content = file.read()

    lines = content.splitlines()

    if content.endswith(("\n", "\r")):
        lines.append("")

    print("\nFile:", filename)
    print("Total lines:", len(lines))
    print("\nClick inside an EMPTY VS Code editor.")
    print("Starting in 20 seconds...\n")

    for i in range(20, 0, -1):
        print(f"Starting in {i} seconds...")
        time.sleep(1)

    print("\nTyping started!\n")

    try:
        for index, raw_line in enumerate(lines):

            if index > 0:
                pyautogui.press("enter")
                time.sleep(random.uniform(0.15, 0.4))

            line = prepare_line(raw_line)

            if line:
                type_line(line, speed)
            else:
                time.sleep(random.uniform(0.5, 1.5))

            stripped = line.lstrip()

            if stripped.startswith(("def ", "class ")):
                time.sleep(random.uniform(1.5, 3.8))

            elif stripped.startswith(
                ("if ", "elif ", "else:", "for ", "while ",
                 "try:", "except ", "with ")
            ):
                time.sleep(random.uniform(0.8, 2.0))

            elif random.random() < 0.3:
                think()

            if (index + 1) % 100 == 0:
                print(
                    f"Progress: {index + 1}/{len(lines)} lines"
                )

        print("\nFinished typing!")

    except KeyboardInterrupt:
        print("\nTyping stopped by user.")

    except pyautogui.FailSafeException:
        print("\nEmergency stop activated.")

    except Exception as error:
        print(f"\nTyping error: {error}")

if __name__ == "__main__":
    filename = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "worker.py"
    )

    speed_input = input(
        "Base typing speed (default 0.16): "
    ).strip()

    try:
        speed = float(speed_input) if speed_input else 0.16

        if speed <= 0:
            raise ValueError

    except ValueError:
        print("Invalid speed. Enter a positive number.")
        sys.exit(1)

    type_code(filename, speed)
