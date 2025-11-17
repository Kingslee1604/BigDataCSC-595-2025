import os
import traceback
from flask import Flask, request, jsonify
from src.local_pipeline_spark import run_vitaldb_random_and_load_bq

app = Flask(__name__)

@app.get("/")
def health():
    return "OK", 200

@app.get("/vitals")
def vitals():
    case_count = request.args.get("case_count", "5")
    try:
        count = int(case_count)
    except ValueError:
        count = 5

    try:
        result = run_vitaldb_random_and_load_bq(case_count=count)
        return jsonify(result)
    except Exception as e:
        # Log full stack trace to Cloud Run logs
        tb = traceback.format_exc()
        print("ERROR in /vitals:", tb)

        # Also return it in the response so we can see it via curl
        return jsonify({
            "error": str(e),
            "traceback": tb,
        }), 500


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port)
