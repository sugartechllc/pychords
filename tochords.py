#! /usr/local/bin/python3
# pylint: disable=C0103
# pylint: disable=C0325

import json
import re
import time
import sys
import requests
import _thread
import urllib.parse

"""
Send CHORDS data structures to a CHORDS instance.

The JSON configuration file must contain at least:
{
      "chords_host": "chords_host.com",
      "skey": "key"
}
It may also contain both of the following, if using the 
CHORDS api key authentication method:
{
      "api_email": "registered chords user email",
      "api_key": "registered chords user api key"
}

It is fine to include all of the configuration
needed by other modules (e.g. FromWxflow and WxflowDecode).

"""

uri_queue = []
uri_queue_lock = _thread.allocate_lock()

# True while the sender is working on a uri it has taken off the queue.
# Protected by uri_queue_lock.
uri_in_flight = False

# Bound on a single send attempt, including DNS resolution. requests'
# own `timeout=` argument only bounds the connect/read phases of an
# already-open socket -- a stalled DNS lookup (e.g. a flaky Wi-Fi
# resolver) can hang indefinitely and would never raise that timeout.
# Each attempt runs in a throwaway thread so we can give up waiting on
# it; a raw _thread (unlike a ThreadPoolExecutor) is never joined at
# interpreter shutdown, so an abandoned, still-hung attempt can't block
# the process from exiting.
SEND_TIMEOUT = 20

# After this many consecutive failures, discard the session and start a
# fresh one, in case a pooled keep-alive connection has gone stale.
SESSION_RESET_THRESHOLD = 5

def redact(text):
    """Return text with any CHORDS keys (api_key= or key=) masked, for logging."""
    return re.sub(r"([?&](?:api_key|key)=)[^&\s]*", r"\1***", str(text))

def _send(session, uri, result):
    """Run in a throwaway thread; records the outcome in `result`."""
    try:
        session.get(uri, timeout=10)
    except Exception as ex:
        result["error"] = ex
    result["done"] = True

def sendRequests(arg):
    """
    Check the queue periodically, and send any waiting URI requests.
    """
    global uri_in_flight
    print("tochords.sendRequests() started")
    session = requests.session()
    consecutive_failures = 0
    while True:
        try:
            # Get a uri from the queue
            uri_queue_lock.acquire()
            if len(uri_queue):
                uri = uri_queue.pop(0)
            else:
                uri = None
            uri_in_flight = uri is not None
            uri_queue_lock.release()

            if uri:
                uri_sent = False
                while not uri_sent:
                    # Transmit the request in its own thread, with a hard
                    # ceiling on the whole attempt (see SEND_TIMEOUT above).
                    result = {"done": False}
                    _thread.start_new_thread(_send, (session, uri, result))

                    deadline = time.time() + SEND_TIMEOUT
                    while not result["done"] and time.time() < deadline:
                        time.sleep(0.05)

                    if not result["done"]:
                        # Give up waiting; the send thread is abandoned
                        # and may complete (or stay stuck) on its own.
                        print(
                            SEND_TIMEOUT,
                            "s timeout sending (possible stuck DNS/network), retrying in 10s"
                        )
                        consecutive_failures += 1
                        time.sleep(10)
                    elif "error" in result:
                        ex = result["error"]
                        print (
                            "Error in ToChords.sendRequests:",
                            str(ex.__class__.__name__), redact(ex), redact(ex.args))
                        # If request is sent too often, we may get a MaxRetryError
                        consecutive_failures += 1
                        time.sleep(2)
                    else:
                        uri_sent = True
                        consecutive_failures = 0
                        print("Sent:", redact(uri))

                    if consecutive_failures >= SESSION_RESET_THRESHOLD:
                        print(
                            consecutive_failures,
                            "consecutive send failures, recreating HTTP session"
                        )
                        session.close()
                        session = requests.session()
                        consecutive_failures = 0

            time.sleep(0.1)
            sys.stdout.flush()
            sys.stderr.flush()
        except Exception as ex:
            # This thread has no supervisor: it's a raw _thread, not a
            # systemd-monitored process, so if an exception escapes this
            # loop (e.g. a broken stdout pipe when journald restarts),
            # the thread silently dies and the queue is never drained
            # again, without systemd's Restart=always ever noticing.
            # Catch everything here so the loop always keeps running.
            print(
                "Unexpected error in tochords.sendRequests loop:",
                str(ex.__class__.__name__), redact(ex))
            time.sleep(1)


def startSender():
    """
    Start the sending thread.
    """
    _thread.start_new_thread(sendRequests, (None,))

def instrumentParam(uri_params):
    """
    Return the url_create parameter which identifies the instrument.
    See buildURI() for the rules.
    """
    inst_id, sensor_id, site, instrument = [
        "" if uri_params.get(name) is None else str(uri_params[name])
        for name in ("inst_id", "sensor_id", "site", "instrument")]

    if bool(site) != bool(instrument):
        raise ValueError("site and instrument must be given together")
    if sum(map(bool, (inst_id, sensor_id, site))) != 1:
        raise ValueError(
            "exactly one of inst_id, sensor_id, or site and instrument must be given")

    if inst_id:
        return "instrument_id=" + inst_id
    if site:
        sensor_id = site + "." + instrument
    return "sensor_id=" + urllib.parse.quote(sensor_id, safe="")

def buildURI(chords_host, uri_params):
    """
    host: The CHORDS host.
    uri_params: Items which will be used to build url_create.
    The instrument must be identified in exactly one of these ways:
      - "inst_id": the numeric instrument id.
      - "sensor_id": the instrument's sensor id string.
      - "site" and "instrument": the WINSLOW slugs, e.g. "mtn_king" and
        "air_thang", sent as sensor_id=<site>.<instrument>.
    Empty or None values count as not given. A ValueError is raised for none,
    more than one, or only one of site and instrument.
    If api_key AND api_email are provided, the CHORDS api key authentication will be used.
    Otherwise, skey must be provided and the deprecated key method will be used.
    {
      "inst_id": "1",
      "skey": "123456",
      "api_email": "registered chords user email", 
      "api_key": "registered chords user api key"
      "test": False,
      "vars": {
        "at": 1511456154,
        "lcount": 0,
        "ldist": 0,
        "pres": 770.0,
        "rh": 33,
        "tdry": 13.43,
        "vbat": 3.46
      }
    }
    """

    chords_uri = "http://" + chords_host + "/measurements/url_create?"
    chords_uri = chords_uri + instrumentParam(uri_params)
    for name, value in uri_params["vars"].items():
        if name != "at" and name != "test":
            var = name + "=" + str(value)
            chords_uri = chords_uri + "&" + var

    if "at" in uri_params["vars"]:
        time_value = uri_params["vars"]["at"]
        # See if this is a unix time or an ISO time string
        if type(time_value) == int:
            ut = time.gmtime(time_value)
            timetag = "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z".format(
                ut[0], ut[1], ut[2], ut[3], ut[4], ut[5])
        else:
            timetag = time_value
        chords_uri = chords_uri + "&at=" + timetag

    if ("api_email" in uri_params) and ("api_key" in uri_params):
        if (uri_params["api_email"] != "") and (uri_params["api_key"] != ""):
            chords_uri = chords_uri + "&" + "email=" + str(uri_params["api_email"])
            chords_uri = chords_uri + "&" + "api_key=" + str(uri_params["api_key"])
    else:
        if "skey" in uri_params:
            if uri_params["skey"] != "":
                chords_uri = chords_uri + "&" + "key=" + str(uri_params["skey"])

    if "test" in uri_params:
        if uri_params["test"]:
            chords_uri = chords_uri + "&" + "test"

    return chords_uri

def submitURI(chords_uri, max_queue):
    """
    Put the uri on the send queue.
    """

    uri_queue_lock.acquire()
    if len(uri_queue) > max_queue:
        print("*** uri_queue full, ignoring message")
    else:
        uri_queue.append(chords_uri)
    uri_queue_lock.release()

def waiting():
    """
    Return the current length of the queue
    """
    n = 0
    uri_queue_lock.acquire()
    n = len(uri_queue)
    uri_queue_lock.release()
    return n

def pending():
    """
    Return the number of unsent uris: those queued, plus any being sent now.
    Unlike waiting(), this only reaches 0 once everything has been sent.
    """
    uri_queue_lock.acquire()
    n = len(uri_queue) + (1 if uri_in_flight else 0)
    uri_queue_lock.release()
    return n

if __name__ == '__main__':

    chords_json = '{\
        "inst_id": "1",\
        "skey": "123456",\
        "vars": {\
        "at": 1511459453,\
        "lcount": 0,\
        "ldist": 0,\
        "pres": 769.2000000000001,\
        "rh": 30,\
        "tdry": 13.91,\
        "vbat": 3.47\
        }\
    }'

    # Start the sender thread.
    startSender()

    if len(sys.argv) != 2:
        print ("Usage:", sys.argv[0], "config_file")
        sys.exit(1)

    config = json.loads(open(sys.argv[1]).read())
    host = config["chords_host"]

    chords_stuff = json.loads(chords_json)
    chords_stuff['skey'] = config['skey']

    print (chords_stuff)
    for i in range(0, 10):
        uri = buildURI(host, chords_stuff)
        submitURI(uri, 20)
        time.sleep(1)

    while True:
        t = time.localtime()
        timestamp = "{:04}-{:02}-{:02} {:02}:{:02}:{:02}".format(t[0], t[1], t[2], t[3], t[4], t[5])
        print (timestamp, "Queue length: {:05}".format(waiting()))
        time.sleep(1)
