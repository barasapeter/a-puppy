
import sys
import requests

BASE_URL = "https://api.derivws.com/trading/v1/options"


def create_session(pat_token, app_id):
    if not pat_token or not app_id:
        raise ValueError("PAT_TOKEN and APP_ID are required.")

    session = requests.Session()
    session.headers.update({
        "Authorization": f"Bearer {pat_token}",
        "Deriv-App-ID": str(app_id),
        "Accept": "application/json",
        "Content-Type": "application/json"
    })

    return session


def api_request(session, method, endpoint):
    response = session.request(
        method,
        f"{BASE_URL}{endpoint}",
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


def get_demo_account(session, account_id=None):
    result = api_request(session, "GET", "/accounts")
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

    if account_id:
        demo_accounts = [
            account for account in demo_accounts
            if account.get("account_id") == account_id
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
            "Specify account_id."
        )

    return demo_accounts[0]


def reset_demo_balance(
    pat_token,
    app_id,
    account_id=None,
    confirm=False,
    verbose=False
):
    session = create_session(pat_token, app_id)

    try:
        if verbose:
            print("Fetching Deriv accounts...")

        account = get_demo_account(session, account_id)

        account_id = account["account_id"]

        if verbose:
            print(f"\nAccount: {account_id}")
            print("Type: Demo")
            print(
                f"Current balance: "
                f"{account.get('balance', 'Unknown')} "
                f"{account.get('currency', 'Unknown')}"
            )

        if confirm:
            answer = input(
                "\nReset demo balance to default? (y/n): "
            ).strip().lower()

            if answer != "y":
                if verbose:
                    print("Reset cancelled.")
                return False

        if verbose:
            print("\nResetting demo balance...")

        result = api_request(
            session,
            "POST",
            f"/accounts/{account_id}/reset-demo-balance"
        )

        if verbose:
            print("\nDemo balance successfully reset!")
            print("Default balance: $10,000 USD")

        return result

    finally:
        session.close()


if __name__ == "__main__":
    try:
        from dotenv import load_dotenv
        import os

        load_dotenv()

        reset_demo_balance(
            pat_token=os.getenv("PAT_TOKEN"),
            app_id=os.getenv("APP_ID"),
            confirm=True,
            verbose=True
        )

    except requests.RequestException as error:
        print(f"\nNetwork error: {error}")
        sys.exit(1)

    except (RuntimeError, ValueError) as error:
        print(f"\nError: {error}")
        sys.exit(1)
