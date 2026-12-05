
import os
import sys
import requests
from dotenv import load_dotenv

load_dotenv()

PAT_TOKEN = os.getenv("PAT_TOKEN")
APP_ID = os.getenv("APP_ID")
ACCOUNT_ID = os.getenv("ACCOUNT_ID")

BASE_URL = "https://api.derivws.com/trading/v1/options"

if not PAT_TOKEN or not APP_ID:
    sys.exit("Missing PAT_TOKEN or APP_ID in .env")

session = requests.Session()
session.headers.update({
    "Authorization": f"Bearer {PAT_TOKEN}",
    "Deriv-App-ID": APP_ID,
    "Accept": "application/json",
    "Content-Type": "application/json"
})


def api_request(method, endpoint):
    url = f"{BASE_URL}{endpoint}"

    response = session.request(
        method,
        url,
        timeout=30
    )

    if not response.ok:
        try:
            error = response.json()
        except ValueError:
            error = response.text

        raise RuntimeError(
            f"Deriv API error ({response.status_code}): {error}"
        )

    if not response.content:
        return {}

    return response.json()


def get_demo_account():
    result = api_request("GET", "/accounts")
    data = result.get("data", [])

    if isinstance(data, dict):
        accounts = data.get("accounts", [data])
    elif isinstance(data, list):
        accounts = data
    else:
        accounts = []

    demo_accounts = [
        account for account in accounts
        if account.get("account_type") == "demo"
    ]

    if ACCOUNT_ID:
        demo_accounts = [
            account for account in demo_accounts
            if account.get("account_id") == ACCOUNT_ID
        ]

    if not demo_accounts:
        raise RuntimeError("No matching demo account found.")

    if len(demo_accounts) > 1:
        available = [
            account.get("account_id")
            for account in demo_accounts
        ]
        raise RuntimeError(
            f"Multiple demo accounts found: {available}. "
            "Set ACCOUNT_ID in .env."
        )

    return demo_accounts[0]


def reset_demo_balance():
    print("Fetching Deriv accounts...")

    account = get_demo_account()

    account_id = account["account_id"]
    balance = account.get("balance", "Unknown")
    currency = account.get("currency", "Unknown")

    print(f"\nAccount: {account_id}")
    print(f"Type: Demo")
    print(f"Current balance: {balance} {currency}")

    confirm = input(
        "\nReset demo balance to default? (y/n): "
    ).strip().lower()

    if confirm != "y":
        print("Reset cancelled.")
        return

    print("\nResetting demo balance...")

    api_request(
        "POST",
        f"/accounts/{account_id}/reset-demo-balance"
    )

    print("\nDemo balance successfully reset!")
    print("Default balance: $10,000 USD")


if __name__ == "__main__":
    try:
        reset_demo_balance()
    except requests.RequestException as error:
        print(f"\nNetwork error: {error}")
        sys.exit(1)
    except RuntimeError as error:
        print(f"\nError: {error}")
        sys.exit(1)
    finally:
        session.close()
