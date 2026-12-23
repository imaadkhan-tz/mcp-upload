"""The browser path.

Most MCP hosts cannot make an HTTP request with a local file on the user's behalf. What
every host and every person can do is open a URL. So a GET on the ticket URL renders a
small form that POSTs back to the same URL. That makes the pattern usable from a chat
window, not only from an agent with a shell.

The form works on its own. A short inline script improves it where scripts run: the
file can be dropped onto the page, one the link would refuse is caught before it is
sent, a progress bar shows how much has gone, and the outcome appears in place. The
script carries a nonce minted for each response, and the page's Content-Security-Policy
allows only a script with that nonce, so the policy still refuses every other script. It
adds no inline event handlers and loads nothing. With scripts off, the plain form posts
as before.

The page never shows uploaded content. A ticket is a credential to send bytes, not to
read them, and this page is the only place a ticket URL is loaded in a browser.
"""

from __future__ import annotations

import json
from html import escape

_STYLE = (
    "body{font-family:system-ui,sans-serif;max-width:36rem;margin:3rem auto;padding:0 1rem;"
    "color:#15181d;background:#f6f6f3}"
    "h1{font-size:1.25rem}p,li{line-height:1.5}code{font-size:.9em;word-break:break-all}"
    "input[type=file]{display:block;margin:1rem 0}"
    "button{font:inherit;padding:.5rem 1rem}"
    "form.drop{outline:2px dashed #4a6fa5;outline-offset:.5rem}"
    "progress{display:block;width:100%;margin:1rem 0}progress[hidden]{display:none}"
)

#: What the page says for an error code. The code itself is shown next to it. Codes that
#: a person sending one file from this page can't cause are left to ``_UNEXPLAINED``.
EXPLAIN = {
    "too_large": "The file is larger than this link allows.",
    "unsupported_media_type": "This link doesn't accept this type of file.",
    "duplicate_file": "This link takes a single file.",
    "missing_file": "No file was sent.",
    "size_mismatch": "This isn't the file that was asked for.",
    "digest_mismatch": "This isn't the file that was asked for.",
    "ticket_used": "This link has already been used.",
    "ticket_expired": "This link has expired.",
    "unknown_ticket": "This link isn't valid.",
    "too_many_uploads": "The server is busy.",
    "too_many_for_owner": "Too many of your uploads are running. Wait for one to finish.",
    "too_slow": "The file was arriving too slowly.",
    "upload_timeout": "The upload took too long.",
    "client_disconnected": "The connection broke before the whole file arrived.",
    "truncated": "The file didn't arrive complete.",
    # Only the script knows these: no answer came, or one from a proxy.
    "connection": "The connection broke before the server answered.",
    "HTTP 413": "A server on the way refused the file as too large.",
}
_UNEXPLAINED = "Something went wrong on the server."
#: Shown once the file is in. The app that asked can't tell that the page is done.
_GO_BACK = "You can close this page and go back to the app that gave you the link."

# Progressive enhancement for the form above it. It sends the same multipart body the
# form would, with XMLHttpRequest because fetch reports no upload progress, and asks
# for JSON so it can show the outcome. Everything it writes goes through textContent,
# so nothing from a response is ever parsed as HTML.
#
# A failed request doesn't say what became of the upload: a proxy can give up waiting
# for one that succeeds, and a refusal sent while the file is still going out can get
# lost. So after any failure the script asks the server about the link.
_SCRIPT = (
    """(function () {
  var form = document.getElementById("upload");
  if (!form || !window.XMLHttpRequest || !window.FormData) return;
  var explain = __EXPLAIN__;
  var input = form.querySelector("input[type=file]");
  var button = form.querySelector("button");
  var bar = document.createElement("progress");
  bar.max = 100;
  bar.value = 0;
  bar.hidden = true;
  var note = document.createElement("p");
  note.setAttribute("role", "status");
  form.appendChild(bar);
  form.parentNode.insertBefore(note, form.nextSibling);
  note.textContent = "You can also drop the file onto this page.";
  var sending = false;

  function element(tag, text) {
    var node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    return node;
  }
  function row(list, key, value) {
    var item = element("li", key + ": ");
    item.appendChild(element("code", String(value)));
    list.appendChild(item);
  }
  function finish(title, content) {
    form.parentNode.replaceChild(content, form);
    document.querySelector("h1").textContent = title;
    document.getElementById("limits").textContent = "";
    note.textContent = "";
  }
  function complete(content) {
    var all = element("div");
    all.appendChild(content);
    all.appendChild(element("p", __GO_BACK__));
    finish("Upload complete", all);
  }
  function reason(code) {
    if (code === "connection") return explain[code];
    return (explain[code] || __UNEXPLAINED__) + " (" + code + ")";
  }
  function retry(text) {
    bar.hidden = true;
    button.disabled = false;
    input.disabled = false;
    note.textContent = text;
  }

  // What the server would refuse, found out before the link is spent on it.
  function accepted(type) {
    if (!input.accept) return true;
    var given = (type || "application/octet-stream").split(";")[0].trim().toLowerCase();
    return input.accept.toLowerCase().split(",").some(function (pattern) {
      return pattern === "*/*" || pattern === given ||
        (pattern.slice(-2) === "/*" && given.indexOf(pattern.slice(0, -1)) === 0);
    });
  }
  function problem(files) {
    var limit = Number(form.getAttribute("data-max-size"));
    if (files.length > 1) return explain.duplicate_file;
    if (limit && files[0].size > limit) return explain.too_large;
    if (!accepted(files[0].type)) return explain.unsupported_media_type;
    return "";
  }

  ["dragenter", "dragover"].forEach(function (name) {
    document.addEventListener(name, function (event) {
      event.preventDefault();
      form.classList.add("drop");
    });
  });
  ["dragleave", "drop"].forEach(function (name) {
    document.addEventListener(name, function (event) {
      event.preventDefault();
      form.classList.remove("drop");
    });
  });
  document.addEventListener("drop", function (event) {
    var files = event.dataTransfer && event.dataTransfer.files;
    if (!files || !files.length || input.disabled) return;
    var item = event.dataTransfer.items && event.dataTransfer.items[0];
    var entry = item && item.webkitGetAsEntry && item.webkitGetAsEntry();
    var wrong = entry && entry.isDirectory ? "Drop a file, not a folder." : problem(files);
    if (wrong) input.value = "";
    else input.files = files;
    note.textContent = wrong || "Selected " + files[0].name + ".";
  });
  input.addEventListener("change", function () {
    note.textContent = input.files.length ? problem(input.files) : "";
  });
  window.addEventListener("beforeunload", function (event) {
    if (sending) event.preventDefault();
  });

  function parsed(request) {
    try {
      return JSON.parse(request.responseText) || {};
    } catch (error) {
      return {};
    }
  }

  // Find out what the person can do next. ``answered`` means the gateway itself refused
  // this file. If it didn't, the upload may still be going on and end well.
  function failed(code, answered) {
    var until = Date.now() + 120000;
    var running = false;
    var misses = 0;

    function decide(link) {
      var used = "A file has arrived through this link.";
      if (code === "ticket_expired") {
        finish("Upload failed", element("p", reason(code) + " Ask for a new link."));
      } else if (link.status === "issued") {
        retry("Upload failed. " + reason(code) + " This link still works, so you can try again.");
      } else if (link.status === "completed") {
        // Another tab may have sent it, so don't call it this file.
        if (answered) finish("Link already used", element("p", used));
        else complete(element("p", used));
      } else if (
        ["failed", "expired", "unknown"].indexOf(link.status) >= 0 ||
        (link.status === "redeemed" && answered && code !== "ticket_used")
      ) {
        var why = answered && code !== "ticket_used" ? code : link.error || code;
        if (link.status === "expired") why = "ticket_expired";
        finish("Upload failed", element("p", reason(why) + " Ask for a new link."));
      } else if (link.status === "redeemed" || running) {
        running = true;
        if (Date.now() > until) {
          finish("Not confirmed", element("p", "The server hasn't said whether the file arrived."));
          return;
        }
        note.textContent = "Waiting for the server to confirm the upload.";
        setTimeout(ask, 2000);
      } else if (misses < 1) {
        misses += 1;
        setTimeout(ask, 1000);
      } else {
        retry(
          (answered ? "Upload failed. " : "Not confirmed. ") + reason(code) +
          " Check your connection and try again."
        );
      }
    }
    function ask() {
      var request = new XMLHttpRequest();
      request.open("GET", form.action);
      request.setRequestHeader("Accept", "application/json");
      request.timeout = 15000;
      request.addEventListener("loadend", function () { decide(parsed(request)); });
      request.send();
    }
    ask();
  }

  form.addEventListener("submit", function (event) {
    if (!input.files || !input.files.length) return;
    event.preventDefault();
    var wrong = problem(input.files);
    if (wrong) {
      note.textContent = wrong;
      return;
    }
    var data = new FormData(form);
    button.disabled = true;
    input.disabled = true;
    // A file saved again after it was chosen can't be read any more in some browsers, and
    // sending it would break off halfway and use up the link. One byte is enough to tell.
    var reader = new FileReader();
    reader.addEventListener("load", function () { send(data); });
    reader.addEventListener("error", function () {
      retry("The file can't be read. It may have changed since you chose it. Choose it again.");
    });
    reader.readAsArrayBuffer(input.files[0].slice(0, 1));
  });

  function send(data) {
    var request = new XMLHttpRequest();
    request.open("POST", form.action);
    request.setRequestHeader("Accept", "application/json");
    request.upload.addEventListener("progress", function (progress) {
      if (!progress.lengthComputable) return;
      var percent = Math.floor((progress.loaded / progress.total) * 100);
      bar.value = percent;
      note.textContent = "Sent " + percent + "%.";
    });
    request.addEventListener("load", function () {
      sending = false;
      var body = parsed(request);
      if (body.status === "completed") {
        var file = body.file || {};
        var list = element("ul");
        row(list, "id", body.id);
        row(list, "name", file.name || "");
        row(list, "size", file.size || 0);
        row(list, "sha-256 (base64url)", (file.digest || {}).value || "");
        complete(list);
      } else {
        var answered = body.status === "failed" && !!body.error;
        failed(answered ? body.error : "HTTP " + request.status, answered);
      }
    });
    request.addEventListener("error", function () {
      sending = false;
      failed("connection", false);
    });
    bar.value = 0;
    bar.hidden = false;
    sending = true;
    note.textContent = "Sending.";
    request.send(data);
  }
})();""".replace("__EXPLAIN__", json.dumps(EXPLAIN))
    .replace("__UNEXPLAINED__", json.dumps(_UNEXPLAINED))
    .replace("__GO_BACK__", json.dumps(_GO_BACK))
)


def _document(title: str, body: str, script: str = "") -> str:
    return (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        '<meta name="referrer" content="no-referrer">'
        f"<title>{escape(title)}</title><style>{_STYLE}</style></head>"
        f"<body>{body}{script}</body></html>"
    )


def form(
    *,
    action: str,
    field_name: str,
    accept: tuple[str, ...],
    max_size: int | None,
    expires_at: str,
    nonce: str | None = None,
) -> str:
    """The upload form. With a ``nonce`` it also carries the enhancing script, which
    runs only if the response's policy names the same nonce."""
    limits: list[str] = []
    if max_size is not None:
        limits.append(f"Maximum size {_human(max_size)}.")
    if accept:
        limits.append("Accepted types: " + escape(", ".join(accept)) + ".")
    limits.append(f"This link expires at {escape(expires_at)} and works once.")
    accept_attr = f' accept="{escape(",".join(accept))}"' if accept else ""
    size_attr = "" if max_size is None else f' data-max-size="{max_size}"'
    body = (
        "<h1>Upload a file</h1>"
        '<p id="limits">' + " ".join(limits) + "</p>"
        f'<form id="upload" method="post" action="{escape(action)}"'
        f' enctype="multipart/form-data"{size_attr}>'
        f'<input type="file" name="{escape(field_name)}" required{accept_attr}>'
        '<button type="submit">Upload</button></form>'
    )
    script = f'<script nonce="{escape(nonce)}">{_SCRIPT}</script>' if nonce else ""
    return _document("Upload a file", body, script)


def explain(code: str) -> str:
    """A sentence for an error code, with the code for whoever has to look into it."""
    return f"{EXPLAIN.get(code, _UNEXPLAINED)} ({code})"


def message(title: str, text: str) -> str:
    return _document(title, f"<h1>{escape(title)}</h1><p>{escape(text)}</p>")


def result(title: str, rows: list[tuple[str, str]]) -> str:
    """The page after an upload that arrived."""
    items = "".join(f"<li>{escape(k)}: <code>{escape(v)}</code></li>" for k, v in rows)
    return _document(title, f"<h1>{escape(title)}</h1><ul>{items}</ul><p>{_GO_BACK}</p>")


def _human(n: int) -> str:
    value = float(n)
    for unit in ("bytes", "KiB", "MiB", "GiB"):
        if value < 1024 or unit == "GiB":
            return f"{value:.0f} {unit}" if unit == "bytes" else f"{value:.1f} {unit}"
        value /= 1024
    return f"{n} bytes"
