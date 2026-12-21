"""Drive test calls through the SIP service in the sealed test network.

Creates trunks and a dispatch rule on the LiveKit server, then places:
  - three outbound calls over UDP (busy, ring-out, answered),
  - a warm-transfer room (customer leg, a consult leg told not to hear the
    customer, and a control leg),
  - a warm transfer whose customer is held the way the application holds one
    (one UpdateParticipant carries the permission and the tilbyderen.hold*
    attributes that name the waiting music and the message): held, released,
    held again, and held for a second transfer until the customer hangs up,
  - the same three outbound calls over TCP plus three at once,
  - six inbound calls, acting as the carrier itself, each listening to what
    the caller hears. On four of them it tells the service, the way the
    application does (attributes set with UpdateParticipant), which message
    to play and what follows it: one call with no instruction (the ringing
    tone only), "wait" (the message between rings, cut off when a second leg
    is brought into the room), "hangup" (the message once, then the service
    hangs up), "hangup" told four seconds late, and "hangup" with a file that
    does not exist. On the sixth the caller is held, with a message only,
    once the other party has arrived.
In `waited` mode it places dials that wait for the answer, the way the
application places manual and consult legs.
It prints what the caller side and the room saw. run.sh collects the rest.
"""
import base64
import hashlib
import hmac
import json
import os
import random
import socket
import sys
import time
import urllib.request

from tonelib import ToneSession, media_address

LK = "http://%s:7880" % os.environ.get("LK_HOST", "sipseal-lk")
SIP_HOST = os.environ.get("SIP_HOST", "sipseal-sip")
CARRIER = os.environ.get("CARRIER_HOST", "sipseal-carrier") + ":5060"
KEY, SECRET = "APItest", "testsecrettestsecrettestsecret12"
MY_IP = socket.gethostbyname(socket.gethostname())


def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=")


def token(room=""):
    now = int(time.time())
    header = b64(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
    video = {"roomCreate": True, "roomList": True}
    if room:
        # room admin calls need the exact room name in the grant
        video.update({"roomAdmin": True, "room": room})
    payload = b64(json.dumps({
        "iss": KEY, "sub": "driver", "nbf": now - 10, "exp": now + 600,
        "video": video,
        "sip": {"admin": True, "call": True},
    }).encode())
    sig = b64(hmac.new(SECRET.encode(), header + b"." + payload, hashlib.sha256).digest())
    return (header + b"." + payload + b"." + sig).decode()


def twirp(service, method, body, room="", timeout=20):
    req = urllib.request.Request(
        "%s/twirp/livekit.%s/%s" % (LK, service, method), data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + token(room)})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as err:
        text = err.read().decode()
        try:
            parsed = json.loads(text)
        except ValueError:
            parsed = {}
        return {"_error": err.code, "_body": text[:300], "_twirp": parsed}


def say(msg):
    print(msg, flush=True)


def now_ms():
    return int(time.time() * 1000)


def drain_scenario():
    """One live call, then a new dial while the service is draining. run.sh sends the stop signal."""
    listed = twirp("SIP", "ListSIPOutboundTrunk", {})
    items = listed.get("items", [])
    trunk = next((t for t in items if t.get("name") == "carrier"), None)
    if not trunk:
        say("drain: no trunk found: %s" % listed)
        sys.exit(1)
    tid = trunk.get("sip_trunk_id") or trunk.get("sipTrunkId")
    out = twirp("SIP", "CreateSIPParticipant", {
        "sip_trunk_id": tid, "sip_call_to": "+4790000208", "room_name": "predial-drainlive",
        "participant_identity": "sip-drainlive", "participant_name": "customer",
        "participant_attributes": {"tb.callId": "drainlive", "tb.orgId": "org1"}, "hide_phone_number": True})
    say("drain: live call placed -> %s" % (out.get("sip_call_id") or out.get("sipCallId") or out))
    time.sleep(5.5)  # run.sh sends SIGTERM about three seconds in
    t0 = time.time()
    out = twirp("SIP", "CreateSIPParticipant", {
        "sip_trunk_id": tid, "sip_call_to": "+4790001486", "room_name": "predial-draindial",
        "participant_identity": "sip-draindial", "participant_name": "customer",
        "participant_attributes": {"tb.callId": "draindial", "tb.orgId": "org1"}, "hide_phone_number": True})
    refused = "_error" in out
    say("drain: new dial while draining -> %s after %.1f s: %s" % (
        "REFUSED" if refused else "ACCEPTED", time.time() - t0, json.dumps(out)[:200]))
    time.sleep(6)
    say("drain done")


def waited_scenario():
    """Dials that wait for the answer (wait_until_answered), with the options the
    application sends. The application reads the carrier's code from the error of
    the request itself: the server SDK turns an error whose metadata has
    sip_status_code into a SipCallError."""
    trunk = twirp("SIP", "CreateSIPOutboundTrunk", {"trunk": {
        "name": "waited-tcp", "address": CARRIER, "numbers": ["+4700000004"],
        "transport": "SIP_TRANSPORT_TCP", "auth_username": "trunkuser", "auth_password": "trunkpass"}})
    tid = trunk.get("sip_trunk_id") or trunk.get("sipTrunkId")
    if not tid:
        say("waited: no trunk: %s" % trunk)
        sys.exit(1)
    cases = (("busy", "+4791000486", "30s", False),
             ("unavailable", "+4791000480", "30s", False),
             ("carrierdown", "+4791000503", "30s", False),
             ("declined", "+4791000603", "30s", False),
             ("ringout", "+4791000000", "3s", False),
             ("answered", "+4791000200", "30s", False),
             ("consult", "+4791001200", "30s", True))
    for name, number, ring, dialtone in cases:
        body = {
            "sip_trunk_id": tid, "sip_call_to": number, "sip_number": "+4700000004",
            "room_name": "manual-" + name, "participant_identity": "sip-waited-" + name,
            "participant_name": "consult" if dialtone else "customer",
            "participant_metadata": json.dumps({"callId": "waited-" + name}),
            "participant_attributes": {"tb.callId": "waited-" + name, "tb.orgId": "org1"},
            "hide_phone_number": True, "include_headers": "SIP_X_HEADERS",
            "ringing_timeout": ring, "max_call_duration": "7200s", "wait_until_answered": True}
        if dialtone:
            body["play_dialtone"] = True
        t0 = time.time()
        try:
            out = twirp("SIP", "CreateSIPParticipant", body, timeout=45)
        except Exception as err:  # no reply at all within the request timeout
            say("waited %s -> NO REPLY after %.1f s: %s" % (name, time.time() - t0, err))
            continue
        elapsed = time.time() - t0
        if "_error" in out:
            err = out.get("_twirp") or {}
            say("waited %s -> ERROR after %.1f s http=%s code=%s meta=%s msg=%s" % (
                name, elapsed, out["_error"], err.get("code"),
                json.dumps(err.get("meta") or {}, sort_keys=True), (err.get("msg") or out["_body"])[:200]))
        else:
            say("waited %s -> OK after %.1f s call=%s" % (
                name, elapsed, out.get("sip_call_id") or out.get("sipCallId") or out))
    time.sleep(5)  # the answered calls are hung up by the far end three seconds after the ACK
    say("waited done")


def tcp_stress(count):
    """Place `count` busy calls over TCP, one after another. The caller counts the outcomes in the logs."""
    trunk = twirp("SIP", "CreateSIPOutboundTrunk", {"trunk": {
        "name": "stress-tcp", "address": CARRIER, "numbers": ["+4700000003"],
        "transport": "SIP_TRANSPORT_TCP", "auth_username": "trunkuser", "auth_password": "trunkpass"}})
    tid = trunk.get("sip_trunk_id") or trunk.get("sipTrunkId")
    if not tid:
        say("stress: no trunk: %s" % trunk)
        sys.exit(1)
    placed = 0
    for i in range(count):
        out = twirp("SIP", "CreateSIPParticipant", {
            "sip_trunk_id": tid, "sip_call_to": "+47600%05d486" % i, "room_name": "predial-stress%d" % i,
            "participant_identity": "sip-stress%d" % i, "participant_name": "customer",
            "participant_attributes": {"tb.callId": "stress%d" % i}, "hide_phone_number": True})
        placed += 0 if "_error" in out else 1
        time.sleep(0.12)
    time.sleep(3)
    say("stress: placed %d of %d" % (placed, count))


def participants(room):
    out = twirp("RoomService", "ListParticipants", {"room": room}, room=room)
    if "_error" in out and out["_error"] != 404:
        say("  ListParticipants error: %s" % out)
    return out.get("participants", [])


if len(sys.argv) > 1 and sys.argv[1] == "waited":
    waited_scenario()
    sys.exit(0)

if len(sys.argv) > 2 and sys.argv[1] == "tcpstress":
    tcp_stress(int(sys.argv[2]))
    sys.exit(0)

if len(sys.argv) > 1 and sys.argv[1] == "drain":
    drain_scenario()
    sys.exit(0)

# ── setup ────────────────────────────────────────────────────────────────────
# The sounds run.sh wrote, named as the application names them: the message
# (3 s of 1600 Hz) and the waiting music (4 s of 1150 Hz, then 4 s of 1450 Hz).
PROMPT_FILE = os.environ.get("PROMPT_FILE", "")
HOLD_MUSIC_FILE = os.environ.get("HOLD_MUSIC_FILE", "")
if not PROMPT_FILE or not HOLD_MUSIC_FILE:
    say("setup: PROMPT_FILE or HOLD_MUSIC_FILE not given")
    sys.exit(2)
trunk = twirp("SIP", "CreateSIPOutboundTrunk", {"trunk": {
    "name": "carrier", "address": CARRIER, "numbers": ["+4700000001"],
    "auth_username": "trunkuser", "auth_password": "trunkpass"}})
trunk_id = trunk.get("sip_trunk_id") or trunk.get("sipTrunkId")
say("outbound trunk: %s" % (trunk_id or trunk))
inbound = twirp("SIP", "CreateSIPInboundTrunk", {"trunk": {
    "name": "in", "allowed_addresses": ["172.16.0.0/12"]}})
inbound_id = inbound.get("sip_trunk_id") or inbound.get("sipTrunkId")
say("inbound trunk: %s" % (inbound_id or inbound))
rule = twirp("SIP", "CreateSIPDispatchRule", {
    "rule": {"dispatch_rule_individual": {"room_prefix": "inbound-org1"}},
    "trunk_ids": [inbound_id], "name": "inbound"})
say("dispatch rule: %s" % (rule.get("sip_dispatch_rule_id") or rule.get("sipDispatchRuleId") or rule))
if not trunk_id or not inbound_id:
    sys.exit(1)


# ── outbound calls ───────────────────────────────────────────────────────────
def dial(name, number, ring_timeout="30s"):
    out = twirp("SIP", "CreateSIPParticipant", {
        "sip_trunk_id": trunk_id, "sip_call_to": number, "room_name": "predial-" + name,
        "participant_identity": "sip-" + name, "participant_name": "customer",
        "participant_attributes": {"tb.callId": name, "tb.orgId": "org1", "tb.role": "customer"},
        "hide_phone_number": True, "ringing_timeout": ring_timeout})
    say("dial %s -> %s" % (name, out.get("sip_call_id") or out.get("sipCallId") or out))


def watch(name, seconds):
    """Poll the room and print each change of the SIP participant's sip.* attributes."""
    last = None
    end = time.time() + seconds
    while time.time() < end:
        ps = [p for p in participants("predial-" + name) if p.get("identity") == "sip-" + name]
        attrs = ps[0].get("attributes", {}) if ps else None
        shown = None if attrs is None else {k: v for k, v in sorted(attrs.items())
                                             if k.startswith("sip.") or k.startswith("lk.sip.")}
        if shown != last:
            say("  %s room view: %s" % (name, "participant gone" if shown is None else json.dumps(shown)))
            last = shown
        time.sleep(0.15)


dial("busy", "+4711111486")
watch("busy", 4)
dial("ringout", "+4722222000", ring_timeout="3s")
watch("ringout", 6)
dial("answered", "+4733333200")
watch("answered", 8)

# Warm transfer: the customer leg is in the room; a consult leg joins the same
# room and is told not to listen to the customer (tilbyderen.consult_mute).
# A third leg without the attribute is the control: it must subscribe.
# Each far end sends its own tone (fake_carrier.TONES), so the carrier's log
# also says who hears whom.
dial("custA", "+4744444208")
time.sleep(1.6)
for identity, number, attrs in (
        ("xfer-muted", "+4755551208", {"tb.role": "consult", "tilbyderen.consult_mute": "sip-custA"}),
        ("xfer-control", "+4755552208", {"tb.role": "consult"})):
    out = twirp("SIP", "CreateSIPParticipant", {
        "sip_trunk_id": trunk_id, "sip_call_to": number, "room_name": "predial-custA",
        "participant_identity": identity, "participant_name": "consult",
        "participant_attributes": attrs, "hide_phone_number": True})
    say("dial %s into predial-custA -> %s" % (identity, out.get("sip_call_id") or out.get("sipCallId") or out))
time.sleep(10.5)  # every leg is hung up by its far end eight seconds after its answer


# ── a held customer: waiting music and a message (transfer_hold) ────────────
# The application holds the customer of a warm transfer with ONE
# UpdateParticipant on the customer's own leg: the permission (it stops
# hearing the room) and five attributes that tell the service what to play
# into that leg instead. The release gives the permission back and clears the
# five in one request too. Both go through the application's
# rooms.setParticipantPermission (apps/server/src/voice/livekit/rooms.ts),
# which set_permission copies.
HOLD_KEYS = ("tilbyderen.hold", "tilbyderen.hold_music", "tilbyderen.hold_message",
             "tilbyderen.hold_first", "tilbyderen.hold_every")


def set_permission(room, identity, change, attributes):
    """UpdateParticipant REPLACES the whole permission set, so the change is
    laid over the leg's current set (a SIP leg must keep can_update_metadata,
    or its own sip.* attributes stop working) and sent with the attributes in
    one request. Returns "" or the error, for the log line."""
    current = twirp("RoomService", "GetParticipant", {"room": room, "identity": identity}, room=room)
    if "_error" in current:
        return " (GetParticipant error %s)" % current["_error"]
    # LiveKit replies with the proto field names, the ones the request takes.
    permission = current["permission"]
    permission.update(change)
    out = twirp("RoomService", "UpdateParticipant", {
        "room": room, "identity": identity, "permission": permission, "attributes": attributes}, room=room)
    return " (error %s)" % out["_error"] if "_error" in out else ""


def hold(who, step, room, identity, token, music, message, first, every):
    """Hold a leg as the application does (transferSteps applyHold). "" names
    no sound; the two times always go with a token."""
    err = set_permission(room, identity, {"can_subscribe": False, "can_publish": True},
                         dict(zip(HOLD_KEYS, (token, music, message, str(first), str(every)))))
    say("%s: hold %s %s set t=%d%s" % (who, step, token, now_ms(), err))


def release(who, step, room, identity, other):
    """Release a leg as the application does (transferSteps releaseHold): the
    permission back and the five attributes cleared ("" deletes one) in one
    request, then the leg subscribed to `other` again at once."""
    err = set_permission(room, identity, {"can_subscribe": True, "can_publish": True}, dict.fromkeys(HOLD_KEYS, ""))
    at = now_ms()
    sids = [t.get("sid") for p in participants(room) if p.get("identity") == other for t in p.get("tracks") or []]
    if sids:
        out = twirp("RoomService", "UpdateSubscriptions", {
            "room": room, "identity": identity, "track_sids": sids, "subscribe": True}, room=room)
        err += " (UpdateSubscriptions error %s)" % out["_error"] if "_error" in out else ""
    else:
        err += " (%s has no track)" % other
    say("%s: hold %s released t=%d%s" % (who, step, at, err))


# A warm transfer of a dialler customer (600 Hz), held four times. A second
# SIP leg stands in for the seller's browser (1000 Hz): like the seller, it
# never stops listening to the customer, so its far end hears whatever the
# customer's side puts into the room, and must never hear the hold's sound.
# The customer's far end hangs up 45 s after its answer, the seller's 60 s.
dial("holdcust", "+4744446245")
time.sleep(1.6)
out = twirp("SIP", "CreateSIPParticipant", {
    "sip_trunk_id": trunk_id, "sip_call_to": "+4755554260", "room_name": "predial-holdcust",
    "participant_identity": "seller-holdcust", "participant_name": "seller",
    "participant_attributes": {"tb.role": "seller"}, "hide_phone_number": True})
say("dial seller-holdcust into predial-holdcust t=%d -> %s" % (
    now_ms(), out.get("sip_call_id") or out.get("sipCallId") or out))
time.sleep(4.4)
room_a, customer_a, seller_a = "predial-holdcust", "sip-holdcust", "seller-holdcust"
sounds = (HOLD_MUSIC_FILE, PROMPT_FILE, 3, 5)  # the message 3 s in, then after every 5 s of music
# xfer-A: held, and the same request sent again a second later (the
# application holds when a colleague accepts and again when the consult
# begins), then released at 16 s. The second request changes nothing in
# LiveKit, so the service is not told of it at all: this shows that the
# application's repeat leaves the hold alone, not the service's own rule for
# the same token, which only its unit test reaches (TestTheHoldsToken).
hold("holdcust", "A1", room_a, customer_a, "xfer-A", *sounds)
time.sleep(1)
hold("holdcust", "A1 again", room_a, customer_a, "xfer-A", *sounds)
time.sleep(15)
release("holdcust", "A1", room_a, customer_a, seller_a)
time.sleep(4)
# A failed commit: held, released 100 ms later (the commit), and held again
# with the same token 100 ms after that (the switch-over failed); released
# six seconds later.
hold("holdcust", "A2", room_a, customer_a, "xfer-A", *sounds)
time.sleep(0.1)
release("holdcust", "A2", room_a, customer_a, seller_a)
time.sleep(0.1)
hold("holdcust", "A3", room_a, customer_a, "xfer-A", *sounds)
time.sleep(6)
release("holdcust", "A3", room_a, customer_a, seller_a)
time.sleep(3)
# xfer-B: a second transfer in the same call. The customer hangs up during it.
hold("holdcust", "A4", room_a, customer_a, "xfer-B", *sounds)
deadline = time.time() + 20
while time.time() < deadline and any(p.get("identity") == customer_a for p in participants(room_a)):
    time.sleep(0.15)
say("holdcust: the customer hung up t=%d" % now_ms())


# ── the same three outbound calls over TCP (what production uses) ───────────
tcp = twirp("SIP", "CreateSIPOutboundTrunk", {"trunk": {
    "name": "carrier-tcp", "address": CARRIER, "numbers": ["+4700000002"],
    "transport": "SIP_TRANSPORT_TCP", "auth_username": "trunkuser", "auth_password": "trunkpass"}})
udp_trunk_id, trunk_id = trunk_id, (tcp.get("sip_trunk_id") or tcp.get("sipTrunkId"))
say("tcp outbound trunk: %s" % (trunk_id or tcp))
dial("tcpbusy", "+4766666486")
watch("tcpbusy", 4)
dial("tcpringout", "+4777777000", ring_timeout="3s")
watch("tcpringout", 6)
dial("tcpanswered", "+4788888200")
watch("tcpanswered", 8)
# three at once: they should share one connection to the carrier
for i in range(3):
    dial("tcpburst%d" % i, "+478888%d486" % i)
time.sleep(4)
trunk_id = udp_trunk_id

# ── inbound calls ────────────────────────────────────────────────────────────
# The driver is the carrier of these calls: it sends the INVITE, answers the
# service's BYE, and hears what the caller hears. The service is told what to
# play the way the application tells it: two attributes on the caller's own
# participant, set with UpdateParticipant and nothing else.
NO_SUCH_FILE = PROMPT_FILE.split("/")[0] + "/" + "0" * 64 + ".wav"
sip_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sip_sock.bind(("0.0.0.0", 5060))
sip_sock.settimeout(0.2)
SIP_TARGET = (socket.gethostbyname(SIP_HOST), 5060)


def parse_sip(data):
    text = data.decode("utf-8", "replace")
    first = text.split("\r\n")[0]
    headers = {}
    for line in text.split("\r\n\r\n")[0].split("\r\n")[1:]:
        k, _, v = line.partition(":")
        headers[k.strip().lower()] = v.strip()
    return first, headers, text.partition("\r\n\r\n")[2]


class InboundCall:
    """One inbound call, from INVITE to hang-up, with the caller sending 700 Hz."""

    def __init__(self, label, number, rtp_port):
        self.label, self.number = label, number
        self.tone = ToneSession(label, 700, say, port=rtp_port)  # the port the offer names
        self.rtp_port = rtp_port
        self.call_id = "in%08x@%s" % (random.getrandbits(32), MY_IP)
        self.base = ["Max-Forwards: 70",
                     "From: <sip:%s@%s>;tag=caller%04x" % (number, MY_IP, random.getrandbits(16)),
                     "Call-ID: " + self.call_id,
                     "Contact: <sip:caller@%s:5060>" % MY_IP]
        self.uri = self.to = self.room = self.identity = None
        self.acked = None
        self.over = False  # the service hung up

    def log(self, msg):
        say("inbound %s: %s" % (self.label, msg))

    def since_ack(self):
        return time.time() - self.acked

    def start(self):
        sdp = "\r\n".join(["v=0", "o=- 1 1 IN IP4 " + MY_IP, "s=-", "c=IN IP4 " + MY_IP, "t=0 0",
                           "m=audio %d RTP/AVP 0 8 101" % self.rtp_port, "a=rtpmap:0 PCMU/8000",
                           "a=rtpmap:8 PCMA/8000", "a=rtpmap:101 telephone-event/8000", "a=fmtp:101 0-16",
                           "a=sendrecv", ""])
        invite = ["INVITE sip:u0047in@%s:5060 SIP/2.0" % SIP_TARGET[0],
                  "Via: SIP/2.0/UDP %s:5060;branch=z9hG4bK%08x" % (MY_IP, random.getrandbits(32)),
                  "To: <sip:u0047in@%s>" % SIP_TARGET[0], "CSeq: 1 INVITE"] + self.base + [
                  "Content-Type: application/sdp", "Content-Length: %d" % len(sdp)]
        t0 = time.time()
        sip_sock.sendto(("\r\n".join(invite) + "\r\n\r\n" + sdp).encode(), SIP_TARGET)
        self.log("INVITE sent")
        contact, answer, seen = None, "", set()
        deadline = time.time() + 10
        while time.time() < deadline and contact is None:
            got = self.receive()
            if not got:
                continue
            first, headers, body = got
            if headers.get("call-id") != self.call_id or not first.startswith("SIP/2.0"):
                continue
            if first not in seen:
                seen.add(first)
                self.log("+%.2fs %s  contact=%s" % (time.time() - t0, first, headers.get("contact", "-")))
            if first.startswith("SIP/2.0 200") and "INVITE" in headers.get("cseq", ""):
                self.to, contact, answer = headers.get("to"), headers.get("contact", ""), body
        if contact is None:
            self.log("no 200 OK within 10 s")
            return False
        self.uri = contact[contact.find("<") + 1:contact.find(">")] if "<" in contact else contact
        ack = ["ACK %s SIP/2.0" % self.uri,
               "Via: SIP/2.0/UDP %s:5060;branch=z9hG4bK%08x" % (MY_IP, random.getrandbits(32)),
               "To: " + self.to, "CSeq: 1 ACK"] + self.base + ["Content-Length: 0"]
        sip_sock.sendto(("\r\n".join(ack) + "\r\n\r\n").encode(), SIP_TARGET)
        self.acked = time.time()
        self.log("ACK sent to %s t=%d" % (self.uri, now_ms()))
        host, port = media_address(answer)
        if not host or not port:
            self.log("no media address in the answer")
            return False
        self.tone.send_to(host, port)
        return True

    def receive(self):
        """One SIP message, or None. A BYE from the service is answered at once."""
        try:
            data, peer = sip_sock.recvfrom(65535)
        except socket.timeout:
            return None
        first, headers, body = parse_sip(data)
        if first.startswith("BYE "):
            reply = ["SIP/2.0 200 OK"] + ["%s: %s" % (k.title(), headers.get(k, ""))
                                         for k in ("via", "from", "to", "call-id", "cseq")] + ["Content-Length: 0"]
            sip_sock.sendto(("\r\n".join(reply) + "\r\n\r\n").encode(), peer)
            if headers.get("call-id") == self.call_id and not self.over:
                self.over = True
                self.log("BYE received t=%d after %.2f s, reason=%s" % (
                    now_ms(), self.since_ack(), headers.get("reason", "-")))
        return first, headers, body

    def listen(self, seconds):
        """Take SIP messages for `seconds`, or until the service has hung up."""
        deadline = time.time() + seconds
        while time.time() < deadline and not self.over:
            self.receive()

    def listen_until(self, since_ack):
        self.listen(since_ack - self.since_ack())

    def find_room(self):
        """The caller's room and participant: the one whose sip.phoneNumber is this caller's."""
        deadline = time.time() + 3
        while time.time() < deadline:
            for r in twirp("RoomService", "ListRooms", {}).get("rooms", []):
                name = r.get("name", "")
                if not name.startswith("inbound-org1"):
                    continue
                for p in participants(name):
                    if (p.get("attributes") or {}).get("sip.phoneNumber") == self.number:
                        self.room, self.identity = name, p.get("identity")
                        self.log("room %s" % name)
                        return True
            self.listen(0.1)
        self.log("the caller's room was not found")
        return False

    def instruct(self, file, then):
        out = twirp("RoomService", "UpdateParticipant", {
            "room": self.room, "identity": self.identity,
            "attributes": {"tilbyderen.prompt_file": file, "tilbyderen.prompt_then": then}}, room=self.room)
        self.log("instruction %s set t=%d after %.2f s%s" % (
            then, now_ms(), self.since_ack(), " (error %s)" % out["_error"] if "_error" in out else ""))

    def agent_leg(self, number):
        """The other party arrives: a second leg into the caller's room. The room
        listens to that leg from the moment it is dialled, so the caller's wait
        ends here. Its far end (the stand-in carrier) answers a second later and
        sends 1000 Hz."""
        out = twirp("SIP", "CreateSIPParticipant", {
            "sip_trunk_id": trunk_id, "sip_call_to": number, "room_name": self.room,
            "participant_identity": "agent-" + self.label, "participant_name": "agent",
            "participant_attributes": {"tb.callId": "agent-" + self.label, "tb.orgId": "org1"},
            "hide_phone_number": True})
        self.log("agent leg dialled into the caller's room t=%d -> %s" % (
            now_ms(), out.get("sip_call_id") or out.get("sipCallId") or out))

    def hang_up(self):
        if self.over:
            return
        bye = ["BYE %s SIP/2.0" % self.uri,
               "Via: SIP/2.0/UDP %s:5060;branch=z9hG4bK%08x" % (MY_IP, random.getrandbits(32)),
               "To: " + self.to, "CSeq: 2 BYE"] + self.base + [
               'Reason: Q.850;cause=16;text="Normal call clearing"', "Content-Length: 0"]
        sip_sock.sendto(("\r\n".join(bye) + "\r\n\r\n").encode(), SIP_TARGET)
        self.log("BYE sent t=%d" % now_ms())
        deadline = time.time() + 2
        while time.time() < deadline:
            got = self.receive()
            if got and got[1].get("call-id") == self.call_id and "BYE" in got[1].get("cseq", ""):
                self.log(got[0])
                return
        self.log("no answer to BYE")

    def end(self):
        self.tone.close()


def inbound(label, number, rtp_port):
    call = InboundCall(label, number, rtp_port)
    if not call.start() or not call.find_room():
        sys.exit(2)
    return call


# 1. No instruction ever comes: the caller hears the ringing tone alone, until
#    the other party arrives six seconds in.
call = inbound("inbound-caller", "+4799999999", 41000)
call.listen_until(6.0)
call.agent_leg("+4733335208")
call.listen(7.5)
call.hang_up()
call.end()
call.listen(4)  # the agent leg is hung up by its far end

# 2. "wait": the caller should hear, counted from the answer, a ring at 0 s,
#    the message from 2 to 5 s, rings from 5 to 25 s, and the message again
#    from 25 s. The other party arrives in the middle of that second playing.
call = inbound("in-wait", "+4799999901", 41002)
call.instruct(PROMPT_FILE, "wait")
call.listen_until(26.4)
call.agent_leg("+4733336208")
call.listen(7.5)
call.hang_up()
call.end()
call.listen(4)

# 3. "hangup": a ring, the message from 2 to 5 s, then the service hangs up.
call = inbound("in-hangup", "+4799999902", 41004)
call.instruct(PROMPT_FILE, "hangup")
call.listen(15)
call.hang_up()  # only if the service did not
call.end()

# 4. "hangup", told four seconds after the answer: the service looks at 2 s
#    (nothing yet) and again one ring later, at 7 s, and plays it then.
call = inbound("in-late", "+4799999903", 41006)
call.listen_until(4.0)
call.instruct(PROMPT_FILE, "hangup")
call.listen(15)
call.hang_up()
call.end()

# 5. "hangup" with a file that does not exist: the service hangs up at the
#    first look, with no message.
call = inbound("in-missing", "+4799999904", 41008)
call.instruct(NO_SUCH_FILE, "hangup")
call.listen(10)
call.hang_up()
call.end()

# 6. A warm transfer of an inbound caller, with a message only. The other
#    party arrives (the ringing tone stops), then the caller is held: two
#    seconds of silence, the message, five seconds of silence, the message
#    again; released at 12 s, in the middle of that second playing, it hears
#    the other party again. The driver never touches the other party's
#    listening. Its far end hangs up 45 s after its answer.
call = inbound("in-hold", "+4799999905", 41010)
call.listen_until(3.0)
call.agent_leg("+4733337245")
call.listen(4)
hold("inbound in-hold", "C", call.room, call.identity, "xfer-C", "", PROMPT_FILE, 2, 5)
call.listen(12)
release("inbound in-hold", "C", call.room, call.identity, "agent-in-hold")
call.listen(4)
call.hang_up()
call.end()
deadline = time.time() + 45
while time.time() < deadline and any(p.get("identity") == "agent-in-hold" for p in participants(call.room)):
    time.sleep(0.5)
time.sleep(2)
say("done")
