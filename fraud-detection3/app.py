from flask import Flask, render_template, request, jsonify
import pickle
import logging
from datetime import datetime
import pandas as pd

app = Flask(__name__)

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')

MODEL_PATH = 'model.pkl'

# Global in-memory list to store transaction history for the dashboard
# In a real app, this would be a database.
transaction_history = []

# Load model at startup
try:
    with open(MODEL_PATH, 'rb') as file:
        model = pickle.load(file)
    logging.info(f"Model loaded successfully from {MODEL_PATH}")
except Exception as e:
    logging.error(f"Failed to load model: {e}")
    model = None

@app.route('/')
def home():
    """Renders the main dashboard."""
    return render_template('index.html', history=reversed(transaction_history[-10:]))

@app.route('/predict', methods=['POST'])
def predict():
    """API endpoint to receive form data, predict, and return result."""
    if not model:
        return jsonify({"error": "Model not loaded. Train the model first."}), 500
        
    try:
        data = request.form
        amount = float(data.get('amount', 0))
        frequency = int(data.get('frequency', 0))
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        # Prepare DataFrame for sklearn
        features = pd.DataFrame({'amount': [amount], 'frequency': [frequency]})
        
        # Predict
        prediction = model.predict(features)[0]
        probabilities = model.predict_proba(features)[0]
        
        pred_label = "FRAUD" if prediction == 1 else "NOT FRAUD"
        confidence = max(probabilities) * 100
        
        # Save to history
        result_entry = {
            "time": timestamp,
            "amount": amount,
            "frequency": frequency,
            "prediction": pred_label,
            "confidence": f"{confidence:.0f}%"
        }
        transaction_history.append(result_entry)
        
        logging.info(f"Prediction made: {result_entry}")
        
        return render_template('index.html', result=result_entry, history=reversed(transaction_history[-10:]))
        
    except Exception as e:
        logging.error(f"Error during prediction: {e}")
        return jsonify({"error": str(e)}), 400

@app.route('/api/add_transaction', methods=['POST'])
def add_transaction():
    """API endpoint for the Spark Consumer to push predictions."""
    try:
        data = request.json
        if not data:
            return jsonify({"error": "No JSON data provided"}), 400
            
        # Ensure we only keep recent ones to prevent memory bloat
        transaction_history.append(data)
        if len(transaction_history) > 50:
            transaction_history.pop(0)
            
        return jsonify({"status": "success"}), 200
    except Exception as e:
        logging.error(f"Error adding transaction via API: {e}")
        return jsonify({"error": str(e)}), 400

@app.route('/api/history', methods=['GET'])
def get_history():
    """API endpoint to fetch the latest transaction history for the frontend."""
    # Return the last 10 transactions reversed for display
    return jsonify(list(reversed(transaction_history[-10:])))

import webbrowser
import threading

def open_browser():
    webbrowser.open_new("http://localhost:5050")

if __name__ == '__main__':
    threading.Timer(1.25, open_browser).start()
    app.run(debug=True, host='0.0.0.0', port=5050, use_reloader=False)
