
import sys
import re
import requests

BASE_URL = "https://api.derivws.com/trading/v1/options"
ENV_FILE = ".env"


def load_credentials():
    credentials = []
    tokens = []
    app_ids = []

    with open(ENV_FILE, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()

            if line.startswith("#"):
                line = line[1:].strip()

            match = re.match(
                r"^(PAT_TOKEN|APP_ID)\s*=\s*(.*?)\s*$",
                line
            )

            if not match:
                continue

            key, value = match.groups()
            value = value.strip().strip('"').strip("'")

            if not value:
                continue

            if key == "PAT_TOKEN":
                tokens.append(value)
            elif key == "APP_ID":
                app_ids.append(value)

    if len(tokens) != len(app_ids):
        raise ValueError(
            f"Credential mismatch: {len(tokens)} PAT_TOKEN(s), "
            f"{len(app_ids)} APP_ID(s)."
        )

    for token, app_id in zip(tokens, app_ids):
        credentials.append({
            "pat_token": token,
            "app_id": app_id
        })

    if not credentials:
        raise ValueError("No credentials found in .env.")

    return credentials


def create_session(pat_token, app_id):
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


def get_demo_accounts(session):
    result = api_request(session, "GET", "/accounts")
    data = result.get("data", [])

    if isinstance(data, dict):
        accounts = data.get("accounts", [data])
    elif isinstance(data, list):
        accounts = data
    else:
        accounts = []

    return [
        account for account in accounts
        if account.get("account_type") == "demo"
    ]


def fetch_all_accounts(credentials):
    all_accounts = []
    seen_accounts = set()

    for index, credential in enumerate(credentials, start=1):
        print(f"Checking credential {index}/{len(credentials)}...")

        session = create_session(
            credential["pat_token"],
            credential["app_id"]
        )

        try:
            accounts = get_demo_accounts(session)

            for account in accounts:
                account_id = account.get("account_id")

                if not account_id or account_id in seen_accounts:
                    continue

                seen_accounts.add(account_id)

                all_accounts.append({
                    "account_id": account_id,
                    "balance": account.get("balance", "Unknown"),
                    "currency": account.get("currency", "Unknown"),
                    "session": session,
                    "credential": index
                })

            session = None

        except Exception as error:
            print(f"Credential {index} failed: {error}")

        finally:
            if session is not None:
                session.close()

    return all_accounts


def display_accounts(accounts):
    print("\n" + "=" * 55)
    print("             DERIV DEMO ACCOUNTS")
    print("=" * 55)

    for index, account in enumerate(accounts, start=1):
        print(
            f"\nAccount {index}: "
            f"{account['balance']} {account['currency']}"
        )
        print(f"Account ID: {account['account_id']}")

    print("\n" + "=" * 55)


def select_accounts(accounts):
    while True:
        selection = input(
            "\nEnter accounts to reset (e.g. 2, 3, 1): "
        ).strip()

        if not selection:
            print("No accounts selected.")
            continue

        if selection.lower() in ("q", "quit", "exit"):
            return []

        try:
            selected = [
                int(number.strip())
                for number in selection.split(",")
            ]

            if len(selected) != len(set(selected)):
                raise ValueError

            if any(
                number < 1 or number > len(accounts)
                for number in selected
            ):
                raise ValueError

            return [
                accounts[number - 1]
                for number in selected
            ]

        except ValueError:
            print(
                f"Invalid selection. Enter account numbers "
                f"between 1 and {len(accounts)}, separated by commas."
            )


def reset_accounts(accounts):
    print("\nThe following accounts will be reset:")

    for index, account in enumerate(accounts, start=1):
        print(
            f"{index}. {account['account_id']} | "
            f"{account['balance']} {account['currency']}"
        )

    confirmation = input(
        "\nConfirm reset? (y/n): "
    ).strip().lower()

    if confirmation != "y":
        print("\nReset cancelled.")
        return

    print("\nStarting resets...\n")

    successful = 0
    failed = 0

    for index, account in enumerate(accounts, start=1):
        account_id = account["account_id"]
        session = account["session"]

        print(
            f"[{index}/{len(accounts)}] Resetting {account_id}..."
        )

        try:
            api_request(
                session,
                "POST",
                f"/accounts/{account_id}/reset-demo-balance"
            )

            print("SUCCESS: Balance reset to $10,000 USD\n")
            successful += 1

        except Exception as error:
            print(f"FAILED: {error}\n")
            failed += 1

    print("=" * 55)
    print("                 RESET SUMMARY")
    print("=" * 55)
    print(f"Successful: {successful}")
    print(f"Failed:     {failed}")
    print(f"Total:      {len(accounts)}")
    print("=" * 55)


def main():
    accounts = []

    try:
        print("Loading credentials...")

        credentials = load_credentials()

        print(f"Found {len(credentials)} credential pairs.\n")

        accounts = fetch_all_accounts(credentials)

        if not accounts:
            print("\nNo demo accounts found.")
            return

        display_accounts(accounts)

        selected_accounts = select_accounts(accounts)

        if not selected_accounts:
            print("\nNo accounts selected. Exiting.")
            return

        reset_accounts(selected_accounts)

    except KeyboardInterrupt:
        print("\nOperation cancelled.")

    except (RuntimeError, ValueError, OSError) as error:
        print(f"\nError: {error}")
        sys.exit(1)

    finally:
        for account in accounts:
            account["session"].close()


if __name__ == "__main__":
    main()
