
import csv
import random
from pathlib import Path

# --------------------------------------------------
# Configuration
# --------------------------------------------------

RANDOM_SEED = 42

NUM_CUSTOMERS = 1000
NUM_ACCOUNTS = 1500
NUM_MERCHANTS = 200

BASE_DIR = Path(__file__).resolve().parents[2]
OUTPUT_DIR = BASE_DIR / "data" / "reference"

random.seed(RANDOM_SEED)

FIRST_NAMES = [
    "Sarah", "Michael", "Emma", "James", "Olivia",
    "Daniel", "Sophia", "David", "Ava", "Noah"
]

LAST_NAMES = [
    "Johnson", "Smith", "Williams", "Brown", "Jones",
    "Miller", "Davis", "Wilson", "Anderson", "Taylor"
]

MERCHANT_CATEGORIES = [
    "GROCERY",
    "FOOD_BEVERAGE",
    "ECOMMERCE",
    "FUEL",
    "TRAVEL",
    "ENTERTAINMENT",
    "HEALTHCARE",
    "RETAIL"
]


# --------------------------------------------------
# CSV writer
# --------------------------------------------------

def write_csv(filename, records, fieldnames):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    file_path = OUTPUT_DIR / filename

    with open(file_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    print(f"Created {file_path} ({len(records)} records)")


# --------------------------------------------------
# Generate customers
# --------------------------------------------------

def generate_customers():
    customers = []

    for i in range(1, NUM_CUSTOMERS + 1):
        customer = {
            "customer_id": f"cust-{i:04d}",
            "customer_name": (
                f"{random.choice(FIRST_NAMES)} "
                f"{random.choice(LAST_NAMES)}"
            ),
            "country": "US",
            "risk_level": random.choices(
                ["LOW", "MEDIUM", "HIGH"],
                weights=[75, 20, 5],
                k=1
            )[0]
        }

        customers.append(customer)

    return customers


# --------------------------------------------------
# Generate accounts
# --------------------------------------------------

def generate_accounts(customers):
    accounts = []

    customer_ids = [
        customer["customer_id"] for customer in customers
    ]

    # First create one account for each customer.
    # Then create additional accounts to reach 1,500.
    account_owners = customer_ids.copy()

    account_owners.extend(
        random.choices(
            customer_ids,
            k=NUM_ACCOUNTS - NUM_CUSTOMERS
        )
    )

    random.shuffle(account_owners)

    for i, customer_id in enumerate(account_owners, start=1):
        account = {
            "account_id": f"acc-{i:04d}",
            "customer_id": customer_id,
            "account_type": random.choice(
                ["CHECKING", "SAVINGS"]
            ),
            "status": random.choices(
                ["ACTIVE", "INACTIVE", "CLOSED"],
                weights=[90, 7, 3],
                k=1
            )[0]
        }

        accounts.append(account)

    return accounts


# --------------------------------------------------
# Generate merchants
# --------------------------------------------------

def generate_merchants():
    merchants = []

    for i in range(1, NUM_MERCHANTS + 1):
        category = random.choice(MERCHANT_CATEGORIES)

        merchant = {
            "merchant_id": f"mer-{i:04d}",
            "merchant_name": f"Merchant_{i:04d}",
            "merchant_category": category,
            "country": "US"
        }

        merchants.append(merchant)

    return merchants


# --------------------------------------------------
# Validate reference data
# --------------------------------------------------

def validate_data(customers, accounts, merchants):
    customer_ids = {
        customer["customer_id"] for customer in customers
    }

    account_ids = {
        account["account_id"] for account in accounts
    }

    merchant_ids = {
        merchant["merchant_id"] for merchant in merchants
    }

    assert len(customers) == NUM_CUSTOMERS
    assert len(accounts) == NUM_ACCOUNTS
    assert len(merchants) == NUM_MERCHANTS

    assert len(customer_ids) == len(customers)
    assert len(account_ids) == len(accounts)
    assert len(merchant_ids) == len(merchants)

    # Every account must belong to an existing customer.
    assert all(
        account["customer_id"] in customer_ids
        for account in accounts
    )

    # Every customer must own at least one account.
    account_customer_ids = {
        account["customer_id"] for account in accounts
    }

    assert customer_ids.issubset(account_customer_ids)

    print("Reference data validation PASSED")


# --------------------------------------------------
# Main
# --------------------------------------------------

def main():
    customers = generate_customers()
    accounts = generate_accounts(customers)
    merchants = generate_merchants()

    validate_data(customers, accounts, merchants)

    write_csv(
        "customers.csv",
        customers,
        ["customer_id", "customer_name", "country", "risk_level"]
    )

    write_csv(
        "accounts.csv",
        accounts,
        ["account_id", "customer_id", "account_type", "status"]
    )

    write_csv(
        "merchants.csv",
        merchants,
        [
            "merchant_id",
            "merchant_name",
            "merchant_category",
            "country"
        ]
    )

    print("All reference datasets generated successfully!")


if __name__ == "__main__":
    main()
