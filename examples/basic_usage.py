import asyncio

from multids.connectors.local import LocalConnector


async def main():
    lc = LocalConnector()

    # write a file (target first, data second)
    await lc.write("./example.txt", b"hello world\n")

    # read it back (returns bytes)
    data = await lc.read("./example.txt")
    print(data.decode(), end="")


if __name__ == "__main__":
    asyncio.run(main())
