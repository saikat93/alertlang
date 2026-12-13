import asyncio

from .storage import migrate

if __name__ == "__main__":
    asyncio.run(migrate())
