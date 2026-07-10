from sqlalchemy import create_engine, text
from getpass import getpass

# -----------------------
# Database Configuration
# -----------------------
host = "localhost"
port = 3306
user = "root"
password = getpass("Password: ")
database = "ecommerce"

engine = create_engine(
    f"mysql+pymysql://{user}:{password}@{host}:{port}/{database}"
)

# -----------------------
# Execute SQL File
# -----------------------
def execute_sql_file(file_path):
    with engine.begin() as conn:
        with open(file_path, "r", encoding="utf-8") as f:
            sql = f.read()

        statements = [
            stmt.strip()
            for stmt in sql.split(";")
            if stmt.strip()
        ]

        for statement in statements:
            conn.execute(text(statement))

        print(f"Successfully executed {len(statements)} statements from {file_path}")

# -----------------------
# Main
# -----------------------
if __name__ == "__main__":

    execute_sql_file("schema.sql")
    execute_sql_file("data.sql")

    print("\nData loaded successfully!")