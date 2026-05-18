import pandas as pd
import numpy as np
from sklearn.ensemble import RandomForestClassifier
import pickle
import logging
from colorama import init, Fore, Style

# Initialize colorama
init(autoreset=True)

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def generate_dataset(num_samples=1000):
    """Generates a synthetic dataset for fraud detection."""
    np.random.seed(42)
    # Generate random amounts and frequencies
    amounts = np.random.randint(10, 15000, num_samples)
    frequencies = np.random.randint(1, 50, num_samples)
    
    # Logic: High amount (> 5000) + high frequency (> 10) = fraud (1), else safe (0)
    fraud_labels = np.where((amounts > 5000) & (frequencies > 10), 1, 0)
    
    df = pd.DataFrame({
        'amount': amounts,
        'frequency': frequencies,
        'fraud': fraud_labels
    })
    return df

def main():
    logging.info(Fore.CYAN + "Generating dataset...")
    df = generate_dataset(2000)
    
    X = df[['amount', 'frequency']]
    y = df['fraud']
    
    logging.info(Fore.CYAN + "Training RandomForestClassifier model...")
    model = RandomForestClassifier(n_estimators=100, random_state=42)
    model.fit(X, y)
    
    # Save the model
    model_path = 'model.pkl'
    with open(model_path, 'wb') as file:
        pickle.dump(model, file)
        
    logging.info(Fore.GREEN + f"Model trained and saved successfully to {model_path}!")
    
if __name__ == '__main__':
    try:
        main()
    except Exception as e:
        logging.error(Fore.RED + f"Error occurred during training: {e}")
