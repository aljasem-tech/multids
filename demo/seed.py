"""Fill the MySQL table ``shop.orders`` with 100,000 orders, and remove the copy in PostgreSQL.

Uses the two databases of docs/quickstart.md. Both ``orders`` tables are dropped first.
"""

import asyncio

import asyncmy
import asyncpg

STATEMENTS = [
    "DROP TABLE IF EXISTS orders",
    """CREATE TABLE orders (
        id INT PRIMARY KEY, customer VARCHAR(100) NOT NULL, total DECIMAL(10, 2), created_at DATETIME
    )""",
    "SET SESSION cte_max_recursion_depth = 100000",
    """INSERT INTO orders
    WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100000)
    SELECT i, ELT(1 + i % 5, 'Ada', 'Grace', 'Linus', 'Guido', 'Margaret'),
           ROUND(5 + (i * 37 % 50000) / 100, 2), '2025-01-01' + INTERVAL i MINUTE
    FROM n""",
]


async def main():
    mysql = await asyncmy.connect(
        host="127.0.0.1", port=3307, user="demo", password="demo", database="shop", autocommit=True
    )
    async with mysql.cursor() as cursor:
        for statement in STATEMENTS:
            await cursor.execute(statement)
    mysql.close()

    postgres = await asyncpg.connect("postgresql://demo:demo@127.0.0.1:5433/warehouse")
    await postgres.execute("DROP TABLE IF EXISTS orders")
    await postgres.close()
    print("100,000 orders in MySQL")


asyncio.run(main())
