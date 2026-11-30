"""Forward one authorized bridge offer and acknowledge only after the other hub commits it."""
import argparse
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from receiver import request


def cycle(local,remote,source_token,peer_token):
    offer=request(local,source_token,"GET","/outbox")
    if offer is None:
        return False
    receipt=request(remote,peer_token,"PUT","/inbox",offer)
    if (receipt["hub"],receipt["id"],receipt["origin"])!=(offer["to"],offer["id"],offer["origin"]):
        raise ValueError("peer acknowledgment differs from the offer")
    request(local,source_token,"PUT","/ack",receipt)
    return True


def transfer(local,remote,source_token,peer_token):
    offer=request(local,source_token,"GET","/transfers")
    if offer is None:
        after=""
        while offer is None:
            try:
                page=request(remote,peer_token,"GET","/requests?after="+after)
            except HTTPError as error:
                if error.code in (404,405):return False
                raise
            if not page:return False
            for pending in page:
                after=pending["id"]
                try:
                    request(local,source_token,"PUT","/pull",pending)
                except HTTPError as error:
                    if error.code in (403,409):continue
                    raise
                offer=request(local,source_token,"GET","/transfers")
                if offer is not None:break
    receipt=request(remote,peer_token,"PUT","/transfers",offer)
    if not receipt["complete"]:
        path="/transfers/"+offer["id"]+"/content"
        with urlopen(Request(local+path,headers={"Authorization":"Bearer "+source_token}),timeout=30) as stream:
            content=stream.read(16*1024*1024+1)
        if len(content)!=offer["size"]:
            raise ValueError("transfer size differs")
        req=Request(remote+path,method="PUT",data=content,headers={"Authorization":"Bearer "+peer_token,"Content-Type":"application/octet-stream"})
        with urlopen(req,timeout=30) as result:
            if result.status!=204:raise ValueError("content upload failed")
        receipt=request(remote,peer_token,"PUT","/transfers",offer)
    if not receipt["complete"] or receipt["hub"]!=offer["to"] or receipt["sha256"]!=offer["sha256"] or receipt["id"]!=offer["id"]:
        raise ValueError("artifact acknowledgment differs")
    request(local,source_token,"PUT","/transfer-acks",receipt)
    return receipt


if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source_bridge");cli.add_argument("destination_bridge");cli.add_argument("--once",action="store_true")
    args=cli.parse_args()
    while True:
        try:
            sent=cycle(args.source_bridge,args.destination_bridge,os.environ["ASCIN_BRIDGE_TOKEN"],os.environ["ASCIN_PEER_TOKEN"])
            copied=transfer(args.source_bridge,args.destination_bridge,os.environ["ASCIN_BRIDGE_TOKEN"],os.environ["ASCIN_PEER_TOKEN"])
            sent=sent or copied
        except URLError:
            if args.once: raise
            sent=False
        if args.once: break
        if not sent: time.sleep(1)
