# Sealed-network call test (Tilbyderen fork)

One command that places real SIP calls, with sound, through a built
`livekit-sip` image and checks every behaviour this fork adds. It exists
because the fork lives next to code that upstream rewrites often, and neither a
clean merge nor a green build proves the fork's behaviour is still there.

    IMAGE=tilbyderen/livekit-sip:v1.25.0-fork ./run.sh

It needs Docker and nothing else, and takes about four minutes. Exit
code 0 means every check passed. The output of the run is left in `out/`.

## Why "sealed"

Everything runs on a docker network created with `--internal`: no container on
it can reach the internet. The carrier, the registrar and the webhook receiver
are small stand-ins (Python, in this folder), and the config holds no real
credential. So the test can never register with, or dial through, a real
carrier. **Never run the image with the production `sip.yaml` anywhere but
production**: its `outbound_registrations` would take over the carrier's
routing of inbound calls.

## What runs

| Container | What it is |
|---|---|
| `<prefix>-sip` | the image under test, with the shape of the production `sip.yaml` and every fork key switched on |
| `<prefix>-lk` | `livekit/livekit-server` (default v1.13.7, the version production runs; override with `LIVEKIT_IMAGE`) |
| `<prefix>-redis` | Redis: LiveKit's bus, and the event stream |
| `<prefix>-carrier` | `fake_carrier.py`: answers INVITEs over UDP and TCP, challenges with 407 first like Telavox, and hangs up with a Q.850 cause |
| `<prefix>-registrar` | `fake_registrar.py`: challenges REGISTER with 401, accepts it with credentials |
| `<prefix>-hook` | `hook.py`: prints the `participant_joined` / `participant_left` webhooks |
| `<prefix>-driver` | `drive.py`: creates trunks and a dispatch rule, places the calls, and acts as the carrier for one inbound call |

`PREFIX` (default `sipseal`) names the containers and the network. `OUT`
(default `./out`) is where logs and the stream dump go.

## Sound

Every stand-in end of an answered call sends a sine wave of its own frequency
as G.711 RTP and prints, five times a second, which known frequencies it hears
coming back (`tonelib.py`). The carrier sends 1000 Hz, or the frequency listed
for the dialled number in `fake_carrier.TONES`; the inbound caller sends
700 Hz; the ringing tone is 425 Hz. So the logs say who heard whom, and when.

The message a caller hears (`inbound_prompts`) is written at the start of
each run, by `tonelib.py` with Python's standard library, exactly as the
application writes one: a 44-byte WAV header, then three seconds of 1600 Hz
(16-bit, mono, 16 kHz), so that it too can be told apart. It goes where the
application would put it, `out/prompts/<organisation id>/<SHA-256 of the
file>.wav`, and that folder is mounted read-only into the image as
`/prompts`, the way production mounts the application's folder. The driver
names the file to a call the way the application does: the attributes
`tilbyderen.prompt_file` and `tilbyderen.prompt_then` on the caller's
participant, set with `UpdateParticipant` (attributes only).

## The calls

- Outbound over UDP: busy (486), ring-out (our own ring timeout), answered then hung up by the far end.
- A warm-transfer room: a customer leg, a consult leg created with `tilbyderen.consult_mute` naming the customer, and a control leg without it. Each far end has its own tone.
- The same three outbound calls over TCP, then three at once.
- Five inbound calls, one after another (the service looks for the
  instruction after 2 s of ringing and again after every further ring; a
  `wait` message is repeated after 20 s of ringing):
  - no instruction: the caller is alone for six seconds, then a second leg is
    brought into the room, and seven and a half seconds later the caller
    hangs up;
  - `wait`, set right after the answer: the caller is alone for 26.4 seconds
    (a ring, the message, twenty seconds of ringing, half of the message
    again), then a second leg arrives in the middle of that second playing;
  - `hangup`, set right after the answer: the service plays the message once
    and hangs up;
  - `hangup`, set four seconds after the answer: after the first look;
  - `hangup` naming a file that does not exist.
- Seven dials that wait for the answer (`wait_until_answered`), with the options
  the application sends for manual and consult legs: busy, unavailable (480),
  carrier failure (503), declined (603), a ring-out, an answered call, and an
  answered consult leg with a dial tone.
- 40 busy calls over TCP to a second stand-in carrier that replies with no
  delay at all (the first one waits 5 ms, as any real network would).

Then one more call is answered and left running, and the image gets SIGTERM
while that call is live, as a drain would send. A new dial is attempted during
the drain.

## What is checked (`check.py`)

- **REGISTER:** both test logins register with credentials; the `livekit_sip_registrations_active` metric shows them; on SIGTERM both are signed out with credentials and the process exits 0.
- **Contact header:** the user part is on the outbound INVITE and on the inbound 180 and 200.
- **Inbound, answered at once:** every inbound call gets its 200 OK within a second (`skip_inbound_subscribe_wait`).
- **Inbound, ringing tone, in sound:** the tone is played once for each inbound call and for no outbound call. With no instruction the caller hears 425 Hz while alone in the room and no message; the tone is gone within a second of the second leg arriving; from then on the caller hears that leg's far end and that far end hears the caller; the caller never hears itself. The service's log says why each wait ended: the other party arrived (twice, once after one whole message), a `hangup` message was played (twice), a `hangup` message could not be played (once).
- **Inbound, a `wait` message, in sound** (`inbound_prompts`): the instruction was there before the first look; the caller hears the message two seconds after the ringing began, all three seconds of it; then the ringing tone again; then the message again, twenty seconds of ringing later and not before; the second leg arrives in the middle of that playing, and the message is cut off there instead of being played out; a second later neither tone nor message is heard and the caller hears the other party; that party's far end hears neither the tone nor the message.
- **Inbound, a `hangup` message:** the caller hears the message two seconds after the ringing began, once and whole; the service sends the caller a BYE after its last sound and within two and a half seconds of it (the message is followed by 300 ms of silence, which carries its last sound out to the caller before the call ends), about five seconds after the answer; the caller's leg leaves its room (`participant_left`).
- **Inbound, an instruction that comes late** (set four seconds after the answer): it is picked up at the next look, one ring after the first: the message begins seven seconds after the ringing did, and the service hangs up after it.
- **Inbound, `hangup` with a file that is not there:** the caller hears no message; the service hangs up right after the first look; its log names the file (an organisation id and a hash, nothing else) as one it could not use; the caller's leg leaves its room.
- **Hang-up code:** `participant_left` carries `sip.statusCode` and `sip.status` with the carrier's code and wording for 486, 480, 503 and 603, and 408 with our own wording for a ring-out; an answered call carries none, and carries `lk.sip.answerTime`.
- **Warm-transfer guard:** the muted consult leg does not subscribe to the customer and the control leg does; and in sound, the muted leg's far end never hears the customer's tone, while it does hear the control leg's, and the control leg's far end hears the customer.
- **TCP:** every TCP call shares one connection; CANCEL and BYE travel over it.
- **Dials that wait for the answer:** a rejected dial fails with the carrier's code in the error itself (`sip_status_code` in the Twirp error metadata, which the server SDK turns into a `SipCallError`); a ring-out fails when the ring time is up, with no SIP code; an answered dial returns right after the answer. The application's circuit breaker and its manual-call and transfer results are built on exactly this, and v1.17.0 and v1.25.0 answer identically.
- **TCP with an instant carrier:** none of the 40 calls ends as "transaction failed to complete". Over TCP a transaction ends the instant its final response is delivered, and upstream's response wait could then pick "ended" over the response (upstream PR #995, carried in this fork). v1.25.0 without the fix loses about 15 % of such calls; a carrier more than about 2 ms away never triggers it.
- **Drain with a live call:** the logins are signed out within two seconds of the signal while the call is still up; the service waits for that call and exits 0 after the far end hangs up; the call's timeline ends normally; a new dial during the drain is refused.
- **Event stream:** entries for every call, no phone number in any entry, the busy / ring-out / answered timelines carry the right codes and reasons, exactly one `sip.call.ended` per call, nothing dropped.
- **The image itself:** it logs no error-level line during the whole run. The call extensions (`pkg/callext`) log one when a room cannot be tied to its call, which would switch three of the behaviours above off.

## What it cannot check

The real carrier. Telavox's own behaviour (its challenge, what it does with our
Contact header, how fast it stops routing after an un-REGISTER), the quality of
real speech over a real network, and load are only seen in production. The
sound here is sine waves between containers on one machine: it proves that
audio is connected the right way round and at the right moment, not how it
sounds.
