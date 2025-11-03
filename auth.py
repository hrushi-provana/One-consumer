"""
Authentication helper module for the merged document processing function
Handles WMT API authentication for the classification service
"""
import logging
import requests
import json
from config import config


class AuthHelper:
    """Helper class for handling authentication with WMT API"""
    
    def __init__(self):
        """Initialize authentication helper"""
        self.token = None
        self.session = requests.Session()  # Use session to maintain headers
        self.login_url = config.LOGIN_URL
        self.login_email = config.LOGIN_EMAIL
        self.login_password = config.LOGIN_PASSWORD
        self.transaction_url = config.TRANSACTION_URL
    
    def login(self) -> bool:
        """
        Perform login to WMT API and store authentication token
        
        Returns:
            bool: True if login successful, False otherwise
        """
        if not all([self.login_url, self.login_email, self.login_password]):
            logging.warning("Login credentials not fully configured")
            return False
        
        try:
            login_payload = {
                "emailAddress": self.login_email,  # Use 'emailAddress' key as expected by API
                "password": self.login_password
            }
            
            logging.info(f"Attempting login to WMT API: {self.login_url}")
            
            response = self.session.post(
                self.login_url,
                json=login_payload,
                headers={'Content-Type': 'application/json'},
                timeout=30
            )
            
            if response.status_code == 200:
                response_data = response.json()
                logging.info(f"Login response received: {response_data}")
                
                # Extract accessToken from the nested response structure
                if response_data.get('isSuccess') and response_data.get('data') and response_data.get('data').get('tokens'):
                    self.token = response_data['data']['tokens'].get('accessToken')
                else:
                    # Fallback to direct access methods
                    self.token = response_data.get('accessToken') or response_data.get('token')
                
                if self.token:
                    # Set token in session headers for future requests
                    self.session.headers.update({
                        'Authorization': f'Bearer {self.token}',
                        'Content-Type': 'application/json'
                    })
                    logging.info("Successfully logged in to WMT API")
                    return True
                else:
                    logging.error(f"Login response did not contain token. Response structure: {response_data}")
                    return False
            else:
                logging.error(f"Login failed with status {response.status_code}: {response.text}")
                return False
                
        except requests.exceptions.Timeout:
            logging.error("Login request timed out")
            return False
        except requests.exceptions.ConnectionError:
            logging.error("Connection error during login")
            return False
        except Exception as e:
            logging.error(f"Login error: {str(e)}")
            return False
    
    def get_auth_headers(self) -> dict:
        """
        Get headers with authentication token for API requests
        
        Returns:
            dict: Headers with authorization token
        """
        if self.token:
            return {
                'Content-Type': 'application/json',
                'Authorization': f'Bearer {self.token}'
            }
        else:
            return {
                'Content-Type': 'application/json'
            }
    
    def is_authenticated(self) -> bool:
        """
        Check if currently authenticated
        
        Returns:
            bool: True if authenticated, False otherwise
        """
        return self.token is not None
    
    def logout(self):
        """Clear authentication token and session headers"""
        self.token = None
        # Clear authorization header from session
        if 'Authorization' in self.session.headers:
            del self.session.headers['Authorization']
        logging.info("Logged out from WMT API")
    
    def check_record_exists(self, file_id: str) -> bool:
        """
        Check if a record exists in WMT API for the given file_id
        
        Args:
            file_id: The file ID to check
            
        Returns:
            bool: True if record exists, False otherwise
        """
        try:
            if not self.is_authenticated():
                logging.error("Not authenticated - cannot check record")
                return False
                
            # GET request to check if record exists
            check_url = f"{self.transaction_url}/{file_id}"
            
            response = self.session.get(check_url, timeout=30)
            
            if response.status_code == 200:
                logging.info(f"Record exists for file_id: {file_id}")
                return True
            elif response.status_code == 404:
                logging.info(f"No record found for file_id: {file_id}")
                return False
            else:
                logging.warning(f"Unexpected status code {response.status_code} when checking record for file_id: {file_id}")
                return False
                
        except requests.exceptions.RequestException as e:
            logging.error(f"Error checking record for file_id {file_id}: {e}")
            return False
        except Exception as e:
            logging.error(f"Unexpected error checking record for file_id {file_id}: {e}")
            return False
    
    def send_to_wmt_api(self, wmt_payload: dict) -> bool:
        """
        Send data to WMT Transaction API with upsert logic (update if exists, create if not)
        
        Args:
            wmt_payload: JSON payload to send to WMT API
            
        Returns:
            bool: True if successful, False otherwise
        """
        try:
            if not self.is_authenticated():
                logging.error("Not authenticated - cannot send to WMT API")
                return False
                
            file_id = wmt_payload.get('file_id')
            if not file_id:
                logging.error("No file_id in payload - cannot proceed with WMT API")
                return False
            
            # Step 1: Check if record exists
            existing_record = self.check_record_exists(file_id)
            
            if existing_record:
                # Step 2a: Update existing record
                logging.info(f"Record exists for file_id {file_id}, updating...")
                return self.update_wmt_record(file_id, wmt_payload)
            else:
                # Step 2b: Create new record
                logging.info(f"No record found for file_id {file_id}, creating new...")
                return self.create_wmt_record(wmt_payload)
                
        except requests.exceptions.RequestException as e:
            logging.error(f"WMT API request error: {e}")
            return False
        except Exception as e:
            logging.error(f"Unexpected WMT API error: {e}")
            return False
    
    def create_wmt_record(self, wmt_payload: dict) -> bool:
        """
        Create a new record in WMT API
        
        Args:
            wmt_payload: JSON payload to send to WMT API
            
        Returns:
            bool: True if successful, False otherwise
        """
        try:
            response = self.session.post(
                self.transaction_url,
                json=wmt_payload,
                timeout=30
            )
            
            if response.status_code in [200, 201]:
                logging.info(f"Successfully created WMT record for file_id: {wmt_payload.get('file_id')}")
                return True
            else:
                logging.error(f"Failed to create WMT record: {response.status_code} - {response.text}")
                return False
                
        except requests.exceptions.RequestException as e:
            logging.error(f"Error creating WMT record: {e}")
            return False
        except Exception as e:
            logging.error(f"Unexpected error creating WMT record: {e}")
            return False
    
    def update_wmt_record(self, file_id: str, wmt_payload: dict) -> bool:
        """
        Update an existing record in WMT API
        
        Args:
            file_id: The file ID to update
            wmt_payload: JSON payload to send to WMT API
            
        Returns:
            bool: True if successful, False otherwise
        """
        try:
            update_url = f"{self.transaction_url}/{file_id}"
            
            response = self.session.put(
                update_url,
                json=wmt_payload,
                timeout=30
            )
            
            if response.status_code in [200, 201, 204]:
                logging.info(f"Successfully updated WMT record for file_id: {file_id}")
                return True
            else:
                logging.error(f"Failed to update WMT record: {response.status_code} - {response.text}")
                return False
                
        except requests.exceptions.RequestException as e:
            logging.error(f"Error updating WMT record: {e}")
            return False
        except Exception as e:
            logging.error(f"Unexpected error updating WMT record: {e}")
            return False


# Global authentication helper instance
auth_helper = AuthHelper()