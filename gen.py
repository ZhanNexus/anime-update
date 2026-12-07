import asyncio

from neonize.aioze.client import NewAClient
from neonize.aioze.events import ConnectedEv

client = NewAClient("db.sqlite3")


@client.event(ConnectedEv)
async def connected(client: NewAClient, message: ConnectedEv):
    print("Connected")


async def main(num):
    await client.PairPhone(num, show_push_notification=True)


if __name__ == "__main__":
    num = input("Number: ")
    asyncio.run(main(num))
