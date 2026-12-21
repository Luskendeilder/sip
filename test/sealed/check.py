"""Read what the sealed-network run left in the output folder and check every fork behaviour.

Prints one line per check and exits 1 if any failed.
"""
import collections
import json
import re
import sys

out = sys.argv[1]


def read(name):
    try:
        return open("%s/%s" % (out, name), encoding="utf-8", errors="replace").read()
    except OSError:
        return ""


driver, sip, carrier = read("driver.log"), read("sip.log"), read("carrier.log")
registrar, hook, stop, metrics = read("registrar.log"), read("hook.log"), read("stop.txt"), read("metrics-running.txt")
stream_raw = read("stream.jsonl")
stream = [json.loads(line) for line in stream_raw.splitlines() if line.strip()]

results = []


def check(name, ok, detail=""):
    results.append(ok)
    print("%s  %s%s" % ("PASS" if ok else "FAIL", name, (" (%s)" % detail) if detail else ""))


def events(call_attr, kind):
    return [r for r in stream if r.get("type") == kind and (r.get("attrs") or {}).get("tb.callId") == call_attr]


print("== the image under test")
check("the service wrote no error-level log line",
      not re.search(r'"level":"error"', sip), "see sip.log")
check("driver finished", driver.rstrip().endswith("done"), "see driver.log")

print("== Telavox login (REGISTER)")
check("both logins registered with credentials",
      len(re.findall(r"expires=(?:180|3600) auth=yes", registrar)) >= 2)
check("the registration metric shows 2 held logins",
      len(re.findall(r'livekit_sip_registrations_active\{[^}]*\} 1', metrics)) == 2)
check("on the stop signal both logins were signed out WITH credentials",
      len(re.findall(r"expires=0 auth=yes", registrar)) == 2)
check("it exited cleanly", "exit_code=0" in stop, stop.strip())

print("== Contact header")
check("outbound INVITE carries the user part",
      "contact=<sip:u0047test@" in carrier)
check("inbound 180 and 200 carry the user part",
      len(re.findall(r"inbound [\w-]+: \+[0-9.]+s SIP/2.0 (?:180|200)[^\n]*contact=<sip:u0047test@", driver)) >= 2)

print("== inbound: answer at once, with ringback")
INBOUND = ("inbound-caller", "in-wait", "in-hangup", "in-late", "in-missing", "in-hold")


def answered_after(label):
    """Seconds from the INVITE to the 200 OK of an inbound call, or None."""
    m = re.search(r"inbound %s: \+([0-9.]+)s SIP/2.0 200 OK" % label, driver)
    return float(m.group(1)) if m else None


slow = [label for label in INBOUND if answered_after(label) is None or answered_after(label) >= 1.0]
check("every inbound call is answered within one second", not slow, "not: %s" % ", ".join(slow) if slow else "")
check("the subscribe wait was skipped", "waitSubscribe: skipped" in sip)
check("ringback started and stopped", "inbound ringback: started" in sip and "inbound ringback: stopped" in sip)
check("the ringing tone was played once for each inbound call, and for no outbound call",
      sip.count("inbound ringback: started") == len(INBOUND), "%d times" % sip.count("inbound ringback: started"))


def log_lines(*msgs):
    """The service's JSON log lines with one of these messages, in the order they were written."""
    found = []
    for line in sip.splitlines():
        if any('"msg":"%s"' % msg in line for msg in msgs) and "{" in line:
            try:
                found.append(json.loads(line[line.index("{"):]))
            except ValueError:
                pass
    return found


stops = log_lines("inbound ringback: stopped")
reasons = collections.Counter((s.get("reason"), s.get("lines")) for s in stops)
check("the waits ended as each call should: three because the other party arrived (one after a message), "
      "two after a message with \"hangup\", one at once for a message that is not there",
      reasons == collections.Counter({("subscribed", 0): 2, ("subscribed", 1): 1, ("hangup", 1): 2, ("hangup", 0): 1}),
      "%s" % dict(reasons))

print("== sound on the inbound call with no instruction")


def tone_windows(text, label):
    """What one endpoint heard: [(time in ms, set of frequencies)], one item per 200 ms."""
    found = re.findall(r"tone %s t=(\d+) heard=(\S+)" % re.escape(label), text)
    return [(int(t), set() if heard == "-" else {int(f) for f in heard.split(",")}) for t, heard in found]


def heard(windows, freq, start=0, end=float("inf")):
    return sum(1 for t, freqs in windows if start <= t < end and freq in freqs)


def first(windows, freq, start=0):
    """When `freq` was first heard at or after `start` (ms), or None."""
    return next((t for t, freqs in windows if t >= start and freq in freqs), None)


def last(windows, freq, start=0, end=float("inf")):
    """When `freq` was last heard (ms) between `start` and `end`, or None."""
    return next((t for t, freqs in reversed(windows) if start <= t < end and freq in freqs), None)


def stamp(text, what):
    m = re.search(what + r"[^\n]*? t=(\d+)", text)
    return int(m.group(1)) if m else None


def stamps(label):
    """When the driver acked, set the instruction, dialled the other party, hung up, and got the service's BYE."""
    return [stamp(driver, "inbound %s: %s" % (label, what))
            for what in ("ACK sent", "instruction", "agent leg dialled", "BYE sent", "BYE received")]


caller = tone_windows(driver, "inbound-caller")
agent_far = tone_windows(carrier, "+4733335208")
acked, _, joined, hung_up, _ = stamps("inbound-caller")
timed = None not in (acked, joined, hung_up)
ringing = heard(caller, 425, acked, joined) if timed else 0
check("the caller hears the ringing tone while nobody else is in the room", ringing >= 3,
      "%d windows of 200 ms" % ringing)
check("and no message: nobody named one", bool(caller) and heard(caller, 1600) == 0,
      "%d windows with 1600 Hz" % heard(caller, 1600))
late = heard(caller, 425, joined + 1000, hung_up) if timed else -1
check("the ringing tone is gone within a second of the other party arriving", late == 0,
      "%d windows with the tone after that" % late)
down = heard(caller, 1000, joined + 1000, hung_up) if timed else 0
check("after that the caller hears the other party", down >= 5, "%d windows" % down)
up = heard(agent_far, 700, joined, hung_up) if timed else 0
check("and the other party hears the caller", up >= 5, "%d windows" % up)
check("the caller does not hear itself", bool(caller) and heard(caller, 700) == 0,
      "%d windows listened to" % len(caller))

print("== inbound: a \"wait\" message between rings")
# run.sh asks for the first look after 2 s of ringing and for 20 s of ringing
# between two plays; the message is three seconds of 1600 Hz. So it plays from
# 2 to 5 s after the answer and again from 25 to 28 s. drive.py brings the
# other party in at about 26.4 s. A window is stamped when its 200 ms have been
# received.
wait = tone_windows(driver, "in-wait")
wait_far = tone_windows(carrier, "+4733336208")
acked, told, joined, hung_up, _ = stamps("in-wait")
check("the instruction was set before the first look", None not in (acked, told) and told - acked < 2000,
      "%s ms after the answer" % (told - acked if None not in (acked, told) else "?"))
ring_1, line_1 = first(wait, 425), first(wait, 1600)
line_2 = first(wait, 1600, line_1 + 5000) if line_1 else None
check("the caller hears the message two seconds after the ringing began",
      None not in (ring_1, line_1) and 1400 <= line_1 - ring_1 <= 2800,
      "%d ms after the first ring" % (line_1 - ring_1) if None not in (ring_1, line_1) else "it is never heard")
whole = heard(wait, 1600, line_1, line_1 + 3400) if line_1 else 0
check("the whole message is played, all three seconds of it", whole >= 13, "%d windows of 200 ms" % whole)
rings_again = heard(wait, 425, line_1 + 2800, line_1 + 4600) if line_1 else 0
check("then the ringing tone again", rings_again >= 3, "%d windows" % rings_again)
between = heard(wait, 1600, line_1 + 3400, line_1 + 22400) if line_1 else -1
check("the message is repeated after twenty seconds of ringing, and not before",
      line_2 is not None and 22600 <= line_2 - line_1 <= 23600 and between == 0,
      "%d ms after the first, %d windows in between" % (line_2 - line_1, between) if line_2 else "it is not heard again")
second = heard(wait, 1600, line_2, hung_up) if None not in (line_2, hung_up) else 0
cut = [s for s in stops if s.get("reason") == "subscribed" and s.get("lines") == 1]
stopped_ms = cut[0].get("afterMs", -1) if cut else -1
check("the other party arrives in the middle of the second playing, and the message is cut off there",
      3 <= second <= 12 and 25500 <= stopped_ms <= 27500,
      "%d windows of it heard, not the 15 of a whole message; the wait ended %d ms after the answer" % (
          second, stopped_ms))
gone = heard(wait, 425, joined + 1000, hung_up) + heard(wait, 1600, joined + 1000, hung_up) \
    if None not in (joined, hung_up) else -1
check("neither the tone nor the message is heard a second after the other party arrived", gone == 0,
      "%d windows" % gone)
down = heard(wait, 1000, joined + 1000, hung_up) if None not in (joined, hung_up) else 0
check("from then on the caller hears the other party", down >= 5, "%d windows" % down)
check("the other party hears neither the ringing tone nor the message",
      len(wait_far) >= 10 and heard(wait_far, 425) == 0 and heard(wait_far, 1600) == 0,
      "%d windows listened to" % len(wait_far))


def left_room(label):
    """Whether the caller's leg of an inbound call left its room (participant_left)."""
    m = re.search(r"inbound %s: room (\S+)" % label, driver)
    return bool(m) and bool(re.search(r"participant_left room=%s " % re.escape(m.group(1)), hook))


print("== inbound: a \"hangup\" message, then the service hangs up")
hang = tone_windows(driver, "in-hangup")
acked, _, _, sent, bye = stamps("in-hangup")
ring_1, line_1, line_end = first(hang, 425), first(hang, 1600), last(hang, 1600)
check("the caller hears the message two seconds after the ringing began",
      None not in (ring_1, line_1) and 1400 <= line_1 - ring_1 <= 2800,
      "%d ms after the first ring" % (line_1 - ring_1) if None not in (ring_1, line_1) else "it is never heard")
check("the whole message, once: no second playing", 13 <= heard(hang, 1600) <= 17,
      "%d windows of 200 ms" % heard(hang, 1600))
# The message's last sound must have reached the caller before the BYE. A
# service that ends the call on the message's last frame sends that sound with
# the BYE, and the window it lies in is then stamped at the BYE itself.
check("the service hangs up (BYE) after the message's last sound, within two and a half seconds of it",
      sent is None and None not in (bye, line_end) and 50 <= bye - line_end <= 2500,
      "BYE %s ms after the last of the message" % (bye - line_end if None not in (bye, line_end) else "never"))
check("the call is over about five seconds after the answer", None not in (acked, bye) and 4500 <= bye - acked <= 8000,
      "%s ms" % (bye - acked if None not in (acked, bye) else "?"))
check("the caller's leg left its room", left_room("in-hangup"))

print("== inbound: an instruction that comes late")
late_w = tone_windows(driver, "in-late")
acked, told, _, sent, bye = stamps("in-late")
ring_1, line_1 = first(late_w, 425), first(late_w, 1600)
check("the instruction was set after the first look",
      None not in (acked, told) and 3000 <= told - acked <= 6000,
      "%s ms after the answer" % (told - acked if None not in (acked, told) else "?"))
check("it is picked up at the next look, one ring later: the message seven seconds after the ringing began",
      None not in (ring_1, line_1) and 6400 <= line_1 - ring_1 <= 7800,
      "%d ms after the first ring" % (line_1 - ring_1) if None not in (ring_1, line_1) else "it is never heard")
check("and the service hangs up after it", sent is None and bye is not None and line_1 is not None and bye > line_1)

print("== inbound: \"hangup\" with a message file that is not there")
gone_w = tone_windows(driver, "in-missing")
acked, _, _, sent, bye = stamps("in-missing")
check("the caller hears no message", bool(gone_w) and heard(gone_w, 1600) == 0, "%d windows" % heard(gone_w, 1600))
check("the service hangs up right after the first look",
      sent is None and None not in (acked, bye) and 1500 <= bye - acked <= 4500,
      "%s ms after the answer" % (bye - acked if None not in (acked, bye) else "never"))
org = read("prompt-file.txt").strip().split("/")[0]
check("the service says which file it could not use, by its name only",
      any(s.get("file") == org + "/" + "0" * 64 + ".wav" for s in log_lines("inbound prompt: cannot use the message file")))
check("the caller's leg left its room", left_room("in-missing"))

print("== hang-up code in the participant_left webhook")


def left(room):
    """The attributes a room's SIP leg had when it left."""
    m = re.search(r"participant_left room=%s [^\n]*attrs=(\{[^\n]*\})" % re.escape(room), hook)
    return json.loads(m.group(1)) if m else {}


check("busy call carries sip.statusCode 486", left("predial-busy").get("sip.statusCode") == "486")
check("our own ring-out carries sip.statusCode 408", left("predial-ringout").get("sip.statusCode") == "408")
wording = {"manual-busy": ("486", "Busy Here"), "manual-unavailable": ("480", "Temporarily Unavailable"),
           "manual-carrierdown": ("503", "Service Unavailable"), "manual-declined": ("603", "Decline"),
           "manual-ringout": ("408", "Request Timeout (ring timeout)")}
wrong = sorted(room for room, (code, text) in wording.items()
               if (left(room).get("sip.statusCode"), left(room).get("sip.status")) != (code, text))
check("every refused or unanswered dial leaves its code and wording (486, 480, 503, 603, 408)", not wrong,
      "wrong for: %s" % ", ".join(wrong) if wrong else "")
check("an answered call leaves no hang-up code",
      all(left(room) and "sip.statusCode" not in left(room) for room in ("predial-answered", "manual-answered")))
check("answered call carries the answer time",
      bool(re.search(r'participant_left room=predial-answered [^\n]*"lk.sip.answerTime": "\d+"', hook)))

print("== warm-transfer guard (tilbyderen.consult_mute)")
hears = collections.defaultdict(set)
skipped = collections.defaultdict(set)
for line in sip.splitlines():
    if '"room":"predial-custA"' not in line:
        continue
    who = re.findall(r'"participant":"([^"]+)"', line)
    if len(who) < 2:
        continue
    if '"msg":"track subscribed"' in line:
        hears[who[0]].add(who[-1])
    elif "consult-mute: skipping subscription" in line:
        skipped[who[0]].add(who[-1])
check("the muted consult leg does not hear the customer",
      "sip-custA" not in hears["xfer-muted"] and "sip-custA" in skipped["xfer-muted"],
      "hears %s" % sorted(hears["xfer-muted"]))
check("a consult leg without the attribute does hear the customer (control)",
      "sip-custA" in hears["xfer-control"])
# The same in sound. The customer's far end sends 600 Hz, the control leg's 1300 Hz.
muted_far, control_far = tone_windows(carrier, "+4755551208"), tone_windows(carrier, "+4755552208")
check("in sound: the muted consult leg never hears the customer",
      len(muted_far) >= 10 and heard(muted_far, 600) == 0,
      "%d windows listened to, %d with the customer" % (len(muted_far), heard(muted_far, 600)))
check("in sound: it does hear the other consult leg", heard(muted_far, 1300) >= 3,
      "%d windows" % heard(muted_far, 1300))
check("in sound: a consult leg without the attribute hears the customer", heard(control_far, 600) >= 3,
      "%d windows" % heard(control_far, 600))

print("== warm transfer: waiting music and a message for the held customer (transfer_hold)")
# drive.py holds the customer of predial-holdcust the way the application
# does, four times: xfer-A with music and a message (the message 3 s in, then
# after every 5 s of music), sent again a second later, released at 16 s;
# xfer-A again, released 100 ms later and held again 100 ms after that (a
# failed commit), released 6 s later; then xfer-B, a second transfer, during
# which the customer's far end hangs up. The music is 4 s of 1150 Hz then 4 s
# of 1450 Hz, the message 3 s of 1600 Hz; the customer's far end sends 600 Hz
# and the seller's 1000 Hz. A window is stamped when its 200 ms have been
# received, so a sound heard within a second is stamped by 1.2 s.
HOLD_SOUNDS = (1150, 1450, 1600)
MUSIC_FILE, MESSAGE_FILE = read("hold-music-file.txt").strip(), read("prompt-file.txt").strip()
hold_log = log_lines("transfer hold: started", "transfer hold: stopped")


def story(token):
    """What the service's log says happened to one hold, in order: "started", or why it stopped."""
    return ["started" if s.get("msg") == "transfer hold: started" else s.get("reason")
            for s in hold_log if s.get("token") == token]


def hold_stops(token):
    """The service's stop lines for one hold, in order."""
    return [s for s in hold_log if s.get("token") == token and s.get("msg") == "transfer hold: stopped"]


check("LiveKit took every hold and release (permission and attributes in one request)",
      bool(re.search(r"holdcust: hold A1 xfer-A set t=", driver))
      and not re.search(r"(?:holdcust|inbound in-hold): hold [^\n]*\(", driver),
      (re.search(r"(?:holdcust|inbound in-hold): hold [^\n]*\([^\n]*", driver) or [""])[0][:160])
check("the service says the hold is on, with its folder",
      any(s.get("dir") == "/prompts" for s in log_lines("transfer hold: on")))
sent = {"xfer-A": (MUSIC_FILE, MESSAGE_FILE, "3", "5"), "xfer-B": (MUSIC_FILE, MESSAGE_FILE, "3", "5"),
        "xfer-C": ("", MESSAGE_FILE, "2", "5")}
started = [s for s in hold_log if s.get("msg") == "transfer hold: started"]
wrong = sorted({str(s.get("token")) for s in started if (s.get("music") or "", s.get("message") or "",
                                                         str(s.get("firstS")), str(s.get("everyS")))
                 != sent.get(s.get("token"))})
refused = [s.get("why") for s in log_lines("transfer hold: refused")]
check("every hold started with the sounds and times the application sent, and none was refused",
      bool(started) and not wrong and not refused,
      "%d started, wrong for %s, refused: %s" % (len(started), wrong, refused))
a_story, a_stops = story("xfer-A"), hold_stops("xfer-A")
check("xfer-A started and was cleared two or three times (the 100 ms release may or may not reach the "
      "service as a change of its own), the first time after two whole messages",
      a_story in (["started", "cleared"] * 2, ["started", "cleared"] * 3) and str(a_stops[0].get("messages")) == "2",
      "%s, messages %s" % (a_story, [s.get("messages") for s in a_stops]))

cust, seller_far = tone_windows(carrier, "+4744446245"), tone_windows(carrier, "+4755554260")
seller_in = stamp(driver, "dial seller-holdcust into predial-holdcust")
h1, r1, h2, h3, r3, h4 = [stamp(driver, "holdcust: hold %s" % what) for what in (
    "A1 xfer-A set", "A1 released", "A2 xfer-A set", "A3 xfer-A set", "A3 released", "A4 xfer-B set")]
cust_end = cust[-1][0] if cust else None  # the customer's far end hung up there
a_timed = None not in (seller_in, h1, r1, h2, h3, r3, h4, cust_end)
before = (heard(cust, 1000, seller_in + 2000, h1), heard(seller_far, 600, seller_in + 2000, h1)) if a_timed else (0, 0)
check("before the hold the customer hears the seller, and the seller the customer", min(before) >= 3,
      "%d and %d windows" % before)

music_1, msg_1 = (first(cust, 1150, h1), first(cust, 1600, h1)) if a_timed else (None, None)
music_4 = first(cust, 1150, h4) if a_timed else None
check("the customer hears the music within a second of being held",
      None not in (music_1, music_4) and music_1 - h1 <= 1200 and music_4 - h4 <= 1200,
      "after %s and %s ms" % (music_1 - h1 if music_1 else "-", music_4 - h4 if music_4 else "-"))
seller_held = heard(cust, 1000, h1 + 500, r1) + heard(cust, 1000, h4 + 500, cust_end + 1) if a_timed else -1
check("and never hears the seller while held", seller_held == 0, "%d windows" % seller_held)

msg_1_end = last(cust, 1600, msg_1, msg_1 + 3600) if msg_1 else None
whole_1 = heard(cust, 1600, msg_1, msg_1 + 3400) if msg_1 else 0
check("the message begins three seconds into the music, and is played whole",
      None not in (music_1, msg_1) and 2400 <= msg_1 - music_1 <= 3600 and whole_1 >= 13,
      "%s ms in, %d windows of 200 ms" % (msg_1 - music_1 if None not in (music_1, msg_1) else "never", whole_1))
tone_1450 = first(cust, 1450, msg_1_end) if msg_1_end else None
resumed = heard(cust, 1150, msg_1_end, tone_1450) if None not in (msg_1_end, tone_1450) else -1
check("after the message the music carries on where it stopped, not from its start", 1 <= resumed <= 7,
      "%d windows of 1150 Hz before its 1450 Hz; from the start it would be about 20" % resumed)
msg_2 = first(cust, 1600, msg_1_end + 1000) if msg_1_end else None
check("the next message comes after five seconds of music: 5.3 s after the first one ended",
      None not in (msg_1_end, msg_2) and msg_2 < r1 and 4700 <= msg_2 - msg_1_end <= 5900,
      "%s ms" % (msg_2 - msg_1_end if None not in (msg_1_end, msg_2) else "never"))
msg_2_end = last(cust, 1600, msg_2, msg_2 + 3600) if msg_2 else None
played_1450 = heard(cust, 1450, tone_1450, msg_2) if None not in (tone_1450, msg_2) else 0
wrapped = heard(cust, 1150, msg_2_end, r1) if msg_2_end else 0
check("then the music wraps round to its start: 1150 Hz again after its 1450 Hz",
      played_1450 >= 10 and wrapped >= 3, "%d windows of 1450 Hz, then %d of 1150 Hz" % (played_1450, wrapped))
# The repeat changes nothing in LiveKit, so the service is never told of it:
# this is the application's repeat seen end to end, not the service's rule for
# the same token (pkg/callext/hold_test.go TestTheHoldsToken covers that).
check("the same request sent again a second in leaves the hold alone (LiveKit sees no change): 1450 Hz "
      "comes after four seconds of music, 7.3 s in, as in one unbroken hold",
      None not in (music_1, tone_1450) and 6700 <= tone_1450 - music_1 <= 7900,
      "%s ms in" % (tone_1450 - music_1 if None not in (music_1, tone_1450) else "never"))

# The seller keeps listening to the customer all along, so anything the hold
# put into the room would reach the seller's far end; and with it the seller's
# headset and the recording.
leaked = sum(heard(seller_far, f) for f in HOLD_SOUNDS)
spans = ((h1 + 500, r1), (h3 + 500, r3), (h4 + 500, cust_end - 1000)) if a_timed else ()
while_held = [freqs for t, freqs in seller_far if any(a <= t < b for a, b in spans)]
through = sum(1 for freqs in while_held if 600 in freqs)
check("the seller's far end never hears the music or the message, and hears the customer all through every hold",
      len(seller_far) >= 50 and leaked == 0 and bool(while_held) and through >= 0.9 * len(while_held),
      "%d windows with a hold sound; the customer in %d of %d windows while held" % (leaked, through, len(while_held)))

after_r1 = sum(heard(cust, f, r1 + 500, h2) for f in HOLD_SOUNDS) if a_timed else -1
back = first(cust, 1000, r1) if a_timed else None
check("after the release no hold sound from half a second on, and the seller again within 3.5 s",
      after_r1 == 0 and back is not None and back < h2 and back - r1 <= 3500,
      "%d windows with a hold sound; the seller after %s ms" % (after_r1, back - r1 if back else "-"))

music_3 = first(cust, 1150, h3) if a_timed else None
again_1150 = heard(cust, 1150, h3 + 500, h3 + 2500) if a_timed else 0
seller_3 = heard(cust, 1000, h3 + 500, r3) if a_timed else -1
check("held again 100 ms after a release (a failed commit): the music within a second, and never the seller",
      music_3 is not None and music_3 - h3 <= 1200 and again_1150 >= 5 and seller_3 == 0,
      "music after %s ms and in %d of the next 10 windows; the seller in %d windows" % (
          music_3 - h3 if music_3 else "-", again_1150, seller_3))

msg_b = first(cust, 1600, h4) if a_timed else None
msg_b_end = last(cust, 1600, msg_b, msg_b + 3600) if msg_b else None
early_1450 = heard(cust, 1450, h4, msg_b_end) if msg_b_end else -1
check("the second transfer (xfer-B) plays the music from its start: three seconds of 1150 Hz, then the "
      "message, and no 1450 Hz before the message has ended",
      None not in (music_4, msg_b) and 2400 <= msg_b - music_4 <= 3600
      and heard(cust, 1150, h4, msg_b) >= 10 and early_1450 == 0,
      "the message %s ms into the music, %d windows of 1450 Hz before its end" % (
          msg_b - music_4 if None not in (music_4, msg_b) else "never", early_1450))
b_story = story("xfer-B")
check("the customer hangs up during it: the hold stops with the reason call-ended",
      b_story == ["started", "call-ended"] and a_timed and cust_end - h4 >= 5000,
      "%s; the customer's far end last heard something %s ms into the hold" % (
          b_story, cust_end - h4 if a_timed else "?"))

print("== inbound: a held caller, with a message only (transfer_hold)")
# drive.py holds the sixth inbound caller (700 Hz) once the other party
# (1000 Hz) has arrived: xfer-C with a message only, two seconds in and then
# after every five seconds of silence, released twelve seconds later.
inh, agent_c = tone_windows(driver, "in-hold"), tone_windows(carrier, "+4733337245")
acked, _, joined, hung_up, _ = stamps("in-hold")
hc, rc = stamp(driver, "inbound in-hold: hold C xfer-C set"), stamp(driver, "inbound in-hold: hold C released")
c_timed = None not in (acked, joined, hung_up, hc, rc)
c_stops = hold_stops("xfer-C")
check("the log: xfer-C started, and was cleared after one whole message",
      story("xfer-C") == ["started", "cleared"] and str(c_stops[0].get("messages")) == "1",
      "%s, messages %s" % (story("xfer-C"), [s.get("messages") for s in c_stops]))
ringing = heard(inh, 425, acked, joined) if c_timed else 0
rang_again = heard(inh, 425, joined + 1000, hung_up) if c_timed else -1
check("the ringing tone stops when the other party arrives, and never comes back, the hold included",
      ringing >= 3 and rang_again == 0, "%d windows before, %d after" % (ringing, rang_again))
before_c = heard(inh, 1000, joined + 2000, hc) if c_timed else 0
check("before the hold the caller hears the other party", before_c >= 3, "%d windows" % before_c)
msg_c = first(inh, 1600, hc) if c_timed else None
quiet_first = sum(1 for t, freqs in inh if hc + 500 <= t < msg_c and freqs) if msg_c else -1
whole_c = heard(inh, 1600, msg_c, msg_c + 3400) if msg_c else 0
# Counted from the request, as there is no music to count from: the service's
# own start (the image runs emulated on the laptop) is in it.
check("held: silence, then the message two seconds in, played whole",
      quiet_first == 0 and 1400 <= msg_c - hc <= 3000 and whole_c >= 13,
      "%s ms in, %d windows of it, %d windows with a sound before it" % (
          msg_c - hc if msg_c else "never", whole_c, quiet_first))
msg_c_end = last(inh, 1600, msg_c, msg_c + 3600) if msg_c else None
msg_c2 = first(inh, 1600, msg_c_end + 1000) if msg_c_end else None
quiet_between = sum(1 for t, freqs in inh if msg_c_end < t < msg_c2 and freqs) if msg_c2 else -1
check("silence between the messages, and the next one after five seconds of it: 5.3 s after the first ended",
      quiet_between == 0 and msg_c2 < rc and 4700 <= msg_c2 - msg_c_end <= 5900,
      "%s ms, %d windows with a sound in between" % (msg_c2 - msg_c_end if msg_c2 else "never", quiet_between))
held_c = sum(heard(inh, f, hc + 500, rc) for f in (1000, 1150, 1450)) if c_timed else -1
check("while held the caller never hears the other party or any music", held_c == 0, "%d windows" % held_c)
back_c = first(inh, 1000, rc) if c_timed else None
after_c = heard(inh, 1600, rc + 500, hung_up) if c_timed else -1
check("after the release the caller hears the other party within 3.5 s, and no message from half a second on",
      back_c is not None and back_c - rc <= 3500 and after_c == 0,
      "the other party after %s ms, %d windows of the message" % (back_c - rc if back_c else "-", after_c))
agent_held = [freqs for t, freqs in agent_c if c_timed and hc + 500 <= t < rc]
caller_heard = sum(1 for freqs in agent_held if 700 in freqs)
check("the other party's far end never hears the message, and hears the caller all through the hold",
      len(agent_c) >= 50 and heard(agent_c, 1600) == 0 and bool(agent_held) and caller_heard >= 0.9 * len(agent_held),
      "%d windows of the message; the caller in %d of %d windows while held" % (
          heard(agent_c, 1600), caller_heard, len(agent_held)))

print("== outbound over TCP")
check("all TCP calls shared one connection to the carrier",
      carrier.count("tcp connection opened") == 1, "%d opened" % carrier.count("tcp connection opened"))
check("cancel and hang-up travelled over TCP",
      "CANCEL over tcp" in carrier and bool(re.search(r"BYE sent[^\n]*transport=tcp", carrier)))

print("== dials that wait for the answer (manual and consult legs)")
waited = read("driver-waited.log")


def waited_line(name):
    m = re.search(r"waited %s -> ([^\n]*)" % name, waited)
    return m.group(1) if m else "no line"


def waited_seconds(name):
    m = re.search(r"after ([0-9.]+) s", waited_line(name))
    return float(m.group(1)) if m else -1.0


rejections = {"busy": 486, "unavailable": 480, "carrierdown": 503, "declined": 603}
missing = sorted(name for name, code in rejections.items()
                 if not re.search(r'^ERROR .*"sip_status_code": "%d"' % code, waited_line(name)))
check("a rejected dial hands the carrier's code to the caller in the error (486, 480, 503, 603)",
      not missing, "missing for: %s" % ", ".join(missing) if missing else "")
check("a ring-out ends the request when the ring time is up, without a SIP code",
      waited_line("ringout").startswith("ERROR") and "sip_status_code" not in waited_line("ringout")
      and 2.5 <= waited_seconds("ringout") <= 6, waited_line("ringout")[:60])
check("an answered dial returns right after the answer",
      waited_line("answered").startswith("OK") and 0.5 <= waited_seconds("answered") <= 5, waited_line("answered")[:40])
check("a consult leg with a dial tone is answered the same way",
      waited_line("consult").startswith("OK") and 0.5 <= waited_seconds("consult") <= 5, waited_line("consult")[:40])

print("== TCP with a carrier that replies instantly (the response-wait race, upstream PR #995)")
carrier0 = read("carrier0.log")
stress = read("driver-stress.log")
lost = len(re.findall(r"transaction failed to complete", sip))
check("all 40 calls were placed", "stress: placed 40 of 40" in stress, stress.strip()[-80:])
check("no call was lost to 'transaction failed to complete'", lost == 0, "%d log lines" % lost)
check("the carrier saw the authenticated INVITE of all 40",
      carrier0.count("auth=yes") == 40, "%d" % carrier0.count("auth=yes"))

print("== event stream")
calls = {r["callId"] for r in stream}
check("the stream has entries for every call", len(calls) >= 70, "%d calls, %d entries" % (len(calls), len(stream)))
# Every number the drivers dial or present, written out: a pattern for "any
# phone number" would also match the millisecond timestamps in the stream.
TEST_NUMBERS = ["4711111486", "4722222000", "4733333200", "4733335208", "4733336208", "4733337245", "4744444208",
                "4744446245", "4755551208", "4755552208", "4755554260", "4766666486", "4777777000", "4788888200",
                "47888880486", "47888881486", "47888882486", "4799999999", "4799999901", "4799999902", "4799999903",
                "4799999904", "4799999905", "4700000001", "4700000002", "4700000003", "4700000004",
                "4791000486", "4791000480", "4791000503", "4791000603", "4791000000",
                "4791000200", "4791001200"] + ["47600%05d486" % i for i in range(40)]
check("no phone number in the stream",
      bool(stream_raw) and not any(n in stream_raw for n in TEST_NUMBERS))
check("busy: failed with 486 and the carrier's cause",
      any(e.get("status") == 486 and "cause=17" in e.get("reason", "") for e in events("busy", "sip.failed")))
check("ring-out: cancel sent, reason timeout",
      any(e.get("reason") == "timeout" for e in events("ringout", "sip.cancel.sent")))
check("answered: answer, then the far end's hang-up with its cause",
      bool(events("answered", "sip.answered.received"))
      and any("cause=16" in e.get("reason", "") for e in events("answered", "sip.bye.received")))
check("every call has exactly one call.ended",
      all(sum(1 for r in stream if r["callId"] == c and r.get("type") == "sip.call.ended") == 1 for c in calls))
check("events over both transports",
      {r.get("transport") for r in stream if r.get("type") == "sip.invite.sent"} >= {"udp", "tcp"})
m = re.search(r'livekit_sip_event_stream_entries_total\{[^}]*result="published"[^}]*\} (\d+)', metrics)
dropped = re.findall(r'livekit_sip_event_stream_entries_total\{[^}]*result="dropped[^}]*\} (\d+)', metrics)
check("nothing was dropped on the way to Redis",
      bool(m) and int(m.group(1)) == len(stream) and all(int(d) == 0 for d in dropped),
      "published %s, in stream %d" % (m.group(1) if m else "?", len(stream)))

print("== stop signal while a call is live (the drain)")
drain = read("driver-drain.log")
after = [json.loads(line) for line in read("stream-after-drain.jsonl").splitlines() if line.strip()]


def clock(text):
    m = re.search(r"(\d\d):(\d\d):(\d\d)", text)
    return int(m.group(1)) * 3600 + int(m.group(2)) * 60 + int(m.group(3)) if m else None


sigterm = clock(read("sigterm-at.txt"))
exited = clock(read("exited-at.txt"))
signed_out = [clock(line) for line in registrar.splitlines() if "expires=0 auth=yes" in line]
# The far end's hang-up of the live call, found by the number the drain driver dialled.
far_end_bye = [clock(line) for line in carrier.splitlines() if "BYE sent" in line and "4790000208" in line]
last_bye = far_end_bye[-1] if far_end_bye else None
m = re.search(r"stop_seconds=(\d+)", stop)
stop_seconds = int(m.group(1)) if m else -1
check("the live call was placed before the stop signal", "drain: live call placed -> SCL_" in drain)
check("the logins were signed out right after the signal, while the call was still up",
      bool(signed_out) and sigterm is not None and last_bye is not None
      and max(signed_out) - sigterm <= 2 and max(signed_out) < last_bye,
      "signal %s, signed out %s, far end hung up %s" % (sigterm, signed_out[-1:] and signed_out[-1], last_bye))
check("the service waited for the live call instead of cutting it",
      stop_seconds >= 3 and exited is not None and last_bye is not None and exited >= last_bye,
      "stopped after %d s" % stop_seconds)
ended = [r for r in after if r.get("type") == "sip.call.ended" and (r.get("attrs") or {}).get("tb.callId") == "drainlive"]
check("that call ended normally: answered, then the far end hung up",
      len(ended) == 1 and ended[0].get("status") == 200 and ended[0].get("reason") == "bye",
      json.dumps(ended[0]) if ended else "no call.ended in the stream")
check("a new dial during the drain was refused", "new dial while draining -> REFUSED" in drain,
      (re.search(r"drain: new dial[^\n]*", drain) or [""])[0][:160] if drain else "no driver log")

print()
print("%d of %d checks passed" % (sum(results), len(results)))
sys.exit(0 if all(results) else 1)
