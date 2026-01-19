from flask import Flask

app = Flask(__name__)


@app.route("/msg", methods=["GET"])
def get_message():
    static_text = "Message service static response"
    print(f"[messages-service] Returning static text: {static_text}")
    return static_text, 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5202, debug=True)
