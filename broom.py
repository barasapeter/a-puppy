
import sys
import re
import time
import json
import asyncio
import logging

from datetime import datetime
from decimal import Decimal, InvalidOperation

import aiohttp


# ============================================================
# CONFIGURATION
# ============================================================

BASE_URL = "https://api.derivws.com/trading/v1/options"
ENV_FILE = ".env"

AUTO_RESET_THRESHOLD = Decimal("10000")
AUTO_RESET_INTERVAL = 5

MAX_CONCURRENT_REQUESTS = 10
REQUEST_TIMEOUT = 30

LOG_FILE = "auto_reset.log"

WIDTH = 66


# ============================================================
# TERMINAL COLORS
# ============================================================

RESET = "\033[0m"
BOLD = "\033[1m"

GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
CYAN = "\033[96m"
DIM = "\033[90m"
WHITE = "\033[97m"


# ============================================================
# LOGGING
# ============================================================

def configure_logging():

    logger = logging.getLogger("DerivAutoReset")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    file_handler = logging.FileHandler(
        LOG_FILE,
        encoding="utf-8"
    )

    file_handler.setFormatter(
        logging.Formatter(
            "%(asctime)s | %(levelname)-8s | %(message)s"
        )
    )

    logger.addHandler(file_handler)

    return logger


logger = configure_logging()


# ============================================================
# REPORTING FUNCTIONS
# ============================================================

def line(char="━"):
    return char * WIDTH


def header(title):

    print(f"\n{CYAN}{line()}{RESET}")
    print(f"{BOLD}{WHITE}  {title}{RESET}")
    print(f"{CYAN}{line()}{RESET}")


def info(label, value):

    print(
        f"  {DIM}{label:<23}{RESET}: {value}"
    )


def success(message):

    print(f"  {GREEN}✓ {message}{RESET}")


def warning(message):

    print(f"  {YELLOW}! {message}{RESET}")


def failure(message):

    print(f"  {RED}✗ {message}{RESET}")


def startup_report(
    mode,
    credentials_count,
    threshold,
    interval,
    concurrency
):

    print(f"\n{CYAN}╔{'═' * 64}╗{RESET}")

    print(
        f"{CYAN}║{RESET}"
        f"{BOLD}{WHITE}{'DERIV ACCOUNT MANAGER':^64}{RESET}"
        f"{CYAN}║{RESET}"
    )

    print(f"{CYAN}╠{'═' * 64}╣{RESET}")

    settings = [
        ("Mode", mode),
        ("Balance threshold", f"{threshold:,.2f}"),
        ("Sweep interval", f"{interval} seconds"),
        ("Max concurrent tasks", concurrency),
        ("Credentials loaded", credentials_count),
        ("Logging", LOG_FILE)
    ]

    for label, value in settings:

        print(
            f"{CYAN}║{RESET}  "
            f"{label:<23}: {str(value):<38}"
            f"{CYAN}║{RESET}"
        )

    print(f"{CYAN}╚{'═' * 64}╝{RESET}")


def sweep_header(cycle):

    now = datetime.now().strftime("%H:%M:%S")

    header(
        f"SWEEP #{cycle}                              {now}"
    )


def sweep_table_header():

    print(
        f"\n  {'ACCOUNT':<14}"
        f"{'BALANCE':>13}   "
        f"{'CURRENCY':<10}"
        f"STATUS"
    )

    print(f"  {'─' * 62}")


def account_row(account_id, balance, currency, status):

    colors = {
        "HEALTHY": GREEN,
        "RESET SUCCESS": GREEN,
        "RESETTING": CYAN,
        "FAILED": RED,
        "SKIPPED": YELLOW
    }

    color = colors.get(status, WHITE)

    balance_text = (
        f"{balance:,.2f}"
        if balance is not None
        else "Unknown"
    )

    print(
        f"  {account_id:<14}"
        f"{balance_text:>13}   "
        f"{currency:<10}"
        f"{color}{status}{RESET}"
    )


def sweep_summary(
    total,
    successful,
    failed,
    healthy,
    skipped,
    next_sweep=None
):

    header("SWEEP SUMMARY")

    info("Accounts scanned", total)

    info(
        "Successful resets",
        f"{GREEN}{successful}{RESET}"
    )

    info(
        "Failed resets",
        f"{RED}{failed}{RESET}"
    )

    info(
        "Healthy accounts",
        f"{GREEN}{healthy}{RESET}"
    )

    info(
        "Skipped accounts",
        f"{YELLOW}{skipped}{RESET}"
    )

    if next_sweep is not None:

        print()

        info(
            "Next sweep",
            f"{next_sweep} seconds"
        )

    print(f"\n{CYAN}{line()}{RESET}")


def reset_failure_report(account_id, error):

    print(f"\n{RED}┌{'─' * 64}┐{RESET}")

    print(
        f"{RED}│{RESET} "
        f"{BOLD}RESET FAILURE{' ' * 49}{RESET}"
        f"{RED}│{RESET}"
    )

    print(f"{RED}├{'─' * 64}┤{RESET}")

    print(
        f"{RED}│{RESET} Account : {account_id:<53}{RED}│{RESET}"
    )

    error_text = str(error)

    for start in range(0, len(error_text), 52):

        chunk = error_text[start:start + 52]

        print(
            f"{RED}│{RESET} Reason  : {chunk:<53}{RED}│{RESET}"
        )

    print(
        f"{RED}│{RESET} Action  : Will retry on next sweep"
        f"{' ' * 18}{RED}│{RESET}"
    )

    print(f"{RED}└{'─' * 64}┘{RESET}")


# ============================================================
# CREDENTIALS
# ============================================================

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

        raise ValueError(
            "No credentials found in .env."
        )

    return credentials


# ============================================================
# ASYNC HTTP SESSION
# ============================================================

def create_session(pat_token, app_id):

    timeout = aiohttp.ClientTimeout(
        total=REQUEST_TIMEOUT
    )

    return aiohttp.ClientSession(
        headers={
            "Authorization": f"Bearer {pat_token}",
            "Deriv-App-ID": str(app_id),
            "Accept": "application/json",
            "Content-Type": "application/json"
        },
        timeout=timeout
    )


async def api_request(session, method, endpoint):

    async with session.request(
        method,
        f"{BASE_URL}{endpoint}"
    ) as response:

        if not response.ok:

            try:

                error = await response.json(
                    content_type=None
                )

            except Exception:

                error = await response.text()

            raise RuntimeError(
                f"Deriv API error ({response.status}): {error}"
            )

        if response.status == 204:
            return {}

        body = await response.read()

        if not body:
            return {}

        try:

            return json.loads(body)

        except ValueError:

            raise RuntimeError(
                f"Invalid JSON response from {endpoint}"
            )


async def close_sessions(sessions):

    await asyncio.gather(
        *[
            session.close()
            for session in sessions
            if not session.closed
        ],
        return_exceptions=True
    )


# ============================================================
# FETCH DEMO ACCOUNTS
# ============================================================

async def get_demo_accounts(session):

    result = await api_request(
        session,
        "GET",
        "/accounts"
    )

    data = result.get("data", [])

    if isinstance(data, dict):

        accounts = data.get(
            "accounts",
            [data]
        )

    elif isinstance(data, list):

        accounts = data

    else:

        accounts = []

    return [
        account for account in accounts
        if account.get("account_type") == "demo"
    ]


async def fetch_credential_accounts(
    index,
    credential,
    session
):

    try:

        accounts = await get_demo_accounts(session)

        logger.info(
            "Credential %s: Found %s demo account(s).",
            index,
            len(accounts)
        )

        result = []

        for account in accounts:

            account_id = account.get("account_id")

            if not account_id:
                continue

            result.append({
                "account_id": account_id,
                "balance": account.get("balance", "Unknown"),
                "currency": account.get("currency", "Unknown"),
                "session": session,
                "credential": index
            })

        return result

    except Exception as error:

        logger.error(
            "Credential %s failed: %s",
            index,
            error
        )

        warning(
            f"Credential {index} query failed: {error}"
        )

        return []


async def fetch_all_accounts(credentials):

    all_accounts = []
    sessions = []

    for credential in credentials:

        sessions.append(
            create_session(
                credential["pat_token"],
                credential["app_id"]
            )
        )

    logger.info(
        "Querying %s credential(s) concurrently.",
        len(credentials)
    )

    try:

        tasks = [
            fetch_credential_accounts(
                index,
                credential,
                sessions[index - 1]
            )
            for index, credential in enumerate(
                credentials,
                start=1
            )
        ]

        results = await asyncio.gather(*tasks)

        seen_accounts = set()

        for credential_accounts in results:

            for account in credential_accounts:

                account_id = account["account_id"]

                if account_id in seen_accounts:
                    continue

                seen_accounts.add(account_id)

                all_accounts.append(account)

        return all_accounts, sessions

    except BaseException:

        await close_sessions(sessions)

        raise


# ============================================================
# BALANCE UTILITIES
# ============================================================

def parse_balance(balance):

    try:

        if isinstance(balance, dict):

            balance = balance.get("balance")

        if balance is None:
            return None

        return Decimal(str(balance))

    except (InvalidOperation, ValueError, TypeError):

        return None


# ============================================================
# MANUAL MODE
# ============================================================

def display_accounts(accounts):

    header("DERIV DEMO ACCOUNTS")

    sweep_table_header()

    for account in accounts:

        account_row(
            account["account_id"],
            parse_balance(account["balance"]),
            account["currency"],
            "HEALTHY"
        )

    print(f"\n{CYAN}{line()}{RESET}")


async def async_input(prompt):

    return await asyncio.to_thread(
        input,
        prompt
    )


async def select_accounts(accounts):

    while True:

        selection = (
            await async_input(
                "\nEnter accounts to reset (e.g. 2, 3, 1): "
            )
        ).strip()

        if not selection:

            warning("No accounts selected.")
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

            warning(
                f"Invalid selection. Enter numbers between "
                f"1 and {len(accounts)}."
            )


async def reset_accounts(accounts):

    header("MANUAL RESET CONFIRMATION")

    for index, account in enumerate(accounts, start=1):

        info(
            f"Account {index}",
            f"{account['account_id']} | "
            f"{account['balance']} {account['currency']}"
        )

    confirmation = (
        await async_input(
            "\nConfirm reset? (y/n): "
        )
    ).strip().lower()

    if confirmation != "y":

        warning("Reset cancelled.")
        return

    semaphore = asyncio.Semaphore(
        MAX_CONCURRENT_REQUESTS
    )

    header("MANUAL RESET OPERATIONS")

    async def reset_one(index, account):

        account_id = account["account_id"]

        async with semaphore:

            try:

                await api_request(
                    account["session"],
                    "POST",
                    f"/accounts/{account_id}/reset-demo-balance"
                )

                return "success"

            except Exception as error:

                logger.error(
                    "MANUAL RESET FAILED | %s | %s",
                    account_id,
                    error
                )

                reset_failure_report(
                    account_id,
                    error
                )

                return "failed"

    results = await asyncio.gather(
        *[
            reset_one(index, account)
            for index, account in enumerate(accounts, start=1)
        ]
    )

    successful = results.count("success")
    failed = results.count("failed")

    header("MANUAL RESET SUMMARY")

    info("Total selected", len(accounts))
    info("Successful resets", f"{GREEN}{successful}{RESET}")
    info("Failed resets", f"{RED}{failed}{RESET}")

    print(f"\n{CYAN}{line()}{RESET}")


# ============================================================
# AUTOMATIC MODE
# ============================================================

async def automatic_reset(accounts, cycle):

    semaphore = asyncio.Semaphore(
        MAX_CONCURRENT_REQUESTS
    )

    sweep_header(cycle)

    sweep_table_header()

    async def process_account(account):

        account_id = account["account_id"]
        currency = account["currency"]

        balance = parse_balance(
            account["balance"]
        )

        if balance is None:

            account_row(
                account_id,
                None,
                currency,
                "SKIPPED"
            )

            return "skipped"

        if balance >= AUTO_RESET_THRESHOLD:

            account_row(
                account_id,
                balance,
                currency,
                "HEALTHY"
            )

            return "healthy"

        # Concurrent reset operation.
        async with semaphore:

            account_row(
                account_id,
                balance,
                currency,
                "RESETTING"
            )

            try:

                await api_request(
                    account["session"],
                    "POST",
                    f"/accounts/{account_id}/reset-demo-balance"
                )

                logger.info(
                    "RESET SUCCESSFUL | %s | Balance: %s %s",
                    account_id,
                    balance,
                    currency
                )

                return "success"

            except Exception as error:

                logger.error(
                    "RESET FAILED | %s | %s",
                    account_id,
                    error
                )

                reset_failure_report(
                    account_id,
                    error
                )

                return "failed"

    results = await asyncio.gather(
        *[
            process_account(account)
            for account in accounts
        ]
    )

    successful = results.count("success")
    failed = results.count("failed")
    healthy = results.count("healthy")
    skipped = results.count("skipped")

    # Display completed resets.
    for account, result in zip(accounts, results):

        if result == "success":

            success(
                f"{account['account_id']} | "
                f"Balance reset successfully"
            )

    sweep_summary(
        total=len(accounts),
        successful=successful,
        failed=failed,
        healthy=healthy,
        skipped=skipped,
        next_sweep=AUTO_RESET_INTERVAL
    )

    logger.info(
        "SWEEP COMPLETE | Total=%s | Success=%s | "
        "Failed=%s | Healthy=%s | Skipped=%s",
        len(accounts),
        successful,
        failed,
        healthy,
        skipped
    )


async def automatic_mode(credentials):

    startup_report(
        mode="AUTOMATIC",
        credentials_count=len(credentials),
        threshold=AUTO_RESET_THRESHOLD,
        interval=AUTO_RESET_INTERVAL,
        concurrency=MAX_CONCURRENT_REQUESTS
    )

    logger.info("Automatic mode started.")

    cycle = 0

    while True:

        cycle += 1

        start_time = time.monotonic()

        accounts = []
        sessions = []

        try:

            # Fetch accounts from every credential.
            accounts, sessions = await fetch_all_accounts(
                credentials
            )

            if not accounts:

                warning(
                    f"Sweep #{cycle}: No demo accounts found."
                )

                logger.warning(
                    "Sweep #%s: No demo accounts found.",
                    cycle
                )

            else:

                # Process all accounts concurrently.
                await automatic_reset(
                    accounts,
                    cycle
                )

        except asyncio.CancelledError:

            raise

        except Exception as error:

            failure(
                f"Sweep #{cycle} failed: {error}"
            )

            logger.exception(
                "Sweep #%s encountered an error.",
                cycle
            )

        finally:

            await close_sessions(sessions)

        # Maintain five-second start-to-start interval.
        elapsed = time.monotonic() - start_time

        remaining = max(
            0,
            AUTO_RESET_INTERVAL - elapsed
        )

        if remaining > 0:

            await asyncio.sleep(remaining)

        else:

            logger.warning(
                "Sweep duration %.2fs exceeded interval.",
                elapsed
            )


# ============================================================
# MODE SELECTION
# ============================================================

async def select_mode():

    header("DERIV ACCOUNT MANAGER")

    print("\n  1. Manual mode")
    print("     Original behaviour: select accounts and confirm.")

    print("\n  2. Automatic mode")
    print("     Automatically reset accounts below 10,000.")

    while True:

        choice = (
            await async_input(
                "\n  Choose operating mode (1/2): "
            )
        ).strip()

        if choice in ("1", "2"):
            return choice

        warning("Invalid choice. Enter 1 or 2.")


# ============================================================
# MAIN
# ============================================================

async def main():

    sessions = []

    try:

        print(f"\n{CYAN}Loading credentials...{RESET}")

        credentials = load_credentials()

        success(
            f"Found {len(credentials)} credential pair(s)."
        )

        mode = await select_mode()

        # ----------------------------------------------------
        # MODE 1: MANUAL
        # ----------------------------------------------------

        if mode == "1":

            startup_report(
                mode="MANUAL",
                credentials_count=len(credentials),
                threshold=AUTO_RESET_THRESHOLD,
                interval=AUTO_RESET_INTERVAL,
                concurrency=MAX_CONCURRENT_REQUESTS
            )

            accounts, sessions = await fetch_all_accounts(
                credentials
            )

            if not accounts:

                warning("No demo accounts found.")
                return

            display_accounts(accounts)

            selected_accounts = await select_accounts(
                accounts
            )

            if not selected_accounts:

                warning("No accounts selected. Exiting.")
                return

            await reset_accounts(selected_accounts)

        # ----------------------------------------------------
        # MODE 2: AUTOMATIC
        # ----------------------------------------------------

        elif mode == "2":

            await automatic_mode(credentials)

    except asyncio.CancelledError:

        raise

    except KeyboardInterrupt:

        print(
            f"\n\n{YELLOW}Operation stopped by user.{RESET}"
        )

        logger.info("Operation stopped by user.")

    except (RuntimeError, ValueError, OSError) as error:

        failure(f"Application error: {error}")

        logger.exception("Application error.")

        sys.exit(1)

    finally:

        await close_sessions(sessions)


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:

        asyncio.run(main())

    except KeyboardInterrupt:

        print(
            f"\n{YELLOW}Program terminated.{RESET}"
        )
