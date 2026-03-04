import subprocess
import sys
import os

import logging
import ujson as json
import time
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from threading import Thread, Lock
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import os
import hashlib
import random
import string
import re
import tempfile
import pycountry
import phonenumbers
from pathlib import Path
import shutil
import gc
import signal

# Configure logging
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)

def install_packages():
    """Install required packages if missing"""
    packages = ["ujson", "pycountry", "phonenumbers", "requests", "psycopg2-binary"]
    for package in packages:
        try:
            __import__(package if package != "psycopg2-binary" else "psycopg2")
        except ImportError:
            logger.info(f"Installing {package}...")
            subprocess.check_call([sys.executable, "-m", "pip", "install", package])

install_packages()

class CountryStorage:
    """Optimized country storage with per-country JSON files, atomic writes, and thread-safe caching"""
    def __init__(self, countries_dir='countries'):
        self.countries_dir = Path(countries_dir)
        self.countries_dir.mkdir(exist_ok=True)
        self.cache = {}
        self.mtimes = {}
        self.index = {}
        self.cache_lock = Lock()
        self.index_lock = Lock()
        self._load_index()

    def _load_index(self):
        """Load or create country index"""
        index_file = self.countries_dir / 'index.json'
        if index_file.exists():
            try:
                with open(index_file, 'r', encoding='utf-8') as f:
                    self.index = json.load(f)
                logger.info(f"Loaded country index with {len(self.index)} codes")
            except Exception as e:
                logger.error(f"Error loading index: {e}")
                self.index = {}
        else:
            self.index = {}

    def _save_index(self):
        """Save country index with atomic write (caller must hold index_lock)"""
        index_file = self.countries_dir / 'index.json'
        temp_path = None
        try:
            with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', 
                                            delete=False, dir=self.countries_dir) as tf:
                json.dump(self.index, tf, ensure_ascii=False)
                temp_path = tf.name
            os.replace(temp_path, index_file)
        except Exception as e:
            logger.error(f"Error saving index: {e}")
            if temp_path and os.path.exists(temp_path):
                try:
                    os.remove(temp_path)
                except:
                    pass

    def cleanup_temp_files(self):
        """Clean up any orphaned temp files in the countries directory"""
        try:
            cleaned_count = 0
            # Clean up various temp file patterns
            temp_patterns = ['tmp*', '*.tmp', '.tmp*', '*~', '*.bak']
            for pattern in temp_patterns:
                for file_path in self.countries_dir.glob(pattern):
                    try:
                        if file_path.is_file():
                            os.remove(file_path)
                            cleaned_count += 1
                            logger.debug(f"Removed temp file: {file_path}")
                    except Exception as e:
                        logger.warning(f"Could not remove temp file {file_path}: {e}")

            if cleaned_count > 0:
                logger.info(f"Cleaned up {cleaned_count} orphaned temp files")
            return cleaned_count
        except Exception as e:
            logger.error(f"Error during temp file cleanup: {e}")
            return 0

    def _get_country_file(self, country_id):
        """Get country file path"""
        return self.countries_dir / f"{country_id}.json"

    def load_country(self, country_id, force_reload=False):
        """Load country data with thread-safe caching"""
        country_file = self._get_country_file(country_id)

        if not country_file.exists():
            return None

        try:
            with self.cache_lock:
                current_mtime = country_file.stat().st_mtime

                if not force_reload and country_id in self.cache:
                    if country_id in self.mtimes and self.mtimes[country_id] == current_mtime:
                        return self.cache[country_id].copy()

            with open(country_file, 'r', encoding='utf-8') as f:
                data = json.load(f)

            with self.cache_lock:
                self.cache[country_id] = data
                self.mtimes[country_id] = current_mtime

            return data

        except Exception as e:
            logger.error(f"Error loading country {country_id}: {e}")
            return None

    def save_country(self, country_id, data):
        """Save country data with atomic write and cache invalidation"""
        country_file = self._get_country_file(country_id)
        temp_path = None

        try:
            with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', 
                                            delete=False, dir=self.countries_dir) as tf:
                json.dump(data, tf, ensure_ascii=False)
                temp_path = tf.name

            os.replace(temp_path, country_file)

            with self.cache_lock:
                if country_id in self.cache:
                    del self.cache[country_id]
                if country_id in self.mtimes:
                    del self.mtimes[country_id]

            logger.info(f"Saved country {country_id}")
            return True

        except Exception as e:
            logger.error(f"Error saving country {country_id}: {e}")
            if temp_path and os.path.exists(temp_path):
                try:
                    os.remove(temp_path)
                except:
                    pass
            return False

    def add_to_index(self, country_code, country_id):
        """Add country to index (supports multiple countries per code)"""
        with self.index_lock:
            if country_code not in self.index:
                self.index[country_code] = []

            if country_id not in self.index[country_code]:
                self.index[country_code].append(country_id)
                self._save_index()

    def generate_country_id(self, country_code, country_name):
        """Generate unique country ID for reusable country codes using country name"""
        import re
        # Sanitize country name for file name (remove special chars, replace spaces)
        sanitized_name = re.sub(r'[^\w\s-]', '', country_name).strip()
        sanitized_name = re.sub(r'[\s]+', '_', sanitized_name)

        with self.index_lock:
            existing_ids = self.index.get(country_code, [])

            # Check if base name already exists
            if sanitized_name not in existing_ids:
                return sanitized_name

            # Add counter for duplicates
            counter = 1
            while True:
                new_id = f"{sanitized_name}_{counter}"
                if new_id not in existing_ids:
                    return new_id
                counter += 1

    def list_all_countries(self, include_numbers=False):
        """List all countries keyed by country_id (each file is a separate entry)

        Args:
            include_numbers: If False (default), excludes numbers array for better performance
        """
        all_countries = {}
        for country_code, country_ids in self.index.items():
            for country_id in country_ids:
                data = self.load_country(country_id)
                if data:
                    entry = {
                        'name': data.get('name'),
                        'flag': data.get('flag'),
                        'code': data.get('code'),
                        'enabled': data.get('enabled', True),
                        'stock': data.get('stock', 0),
                        'per_otp_earn': data.get('per_otp_earn', 0),
                        'country_id': country_id
                    }
                    if include_numbers:
                        entry['numbers'] = data.get('numbers', [])
                    all_countries[country_id] = entry

        return all_countries

    def get_country_numbers(self, country_code):
        """Get numbers for a specific country (lazy loading)"""
        country_ids = self.index.get(country_code, [])
        all_numbers = []
        for country_id in country_ids:
            data = self.load_country(country_id)
            if data:
                all_numbers.extend(data.get('numbers', []))
        return all_numbers

    def remove_from_index(self, country_code, country_id=None):
        """Remove country from index. If country_id is None, removes entire country_code entry."""
        with self.index_lock:
            if country_code not in self.index:
                return False

            if country_id is None:
                del self.index[country_code]
            else:
                if country_id in self.index[country_code]:
                    self.index[country_code].remove(country_id)
                    if not self.index[country_code]:
                        del self.index[country_code]

            self._save_index()
            logger.info(f"Removed from index: country_code={country_code}, country_id={country_id}")
            return True

    def delete_country(self, country_code):
        """Delete a country completely - removes files, cache, and index entry"""
        try:
            country_ids = self.index.get(country_code, [])

            if not country_ids:
                logger.warning(f"Country code {country_code} not found in index")
                return False

            for country_id in country_ids:
                country_file = self._get_country_file(country_id)
                if country_file.exists():
                    try:
                        os.remove(country_file)
                        logger.info(f"Deleted country file: {country_file}")
                    except Exception as e:
                        logger.error(f"Error deleting country file {country_file}: {e}")

                with self.cache_lock:
                    if country_id in self.cache:
                        del self.cache[country_id]
                    if country_id in self.mtimes:
                        del self.mtimes[country_id]

            self.remove_from_index(country_code)

            logger.info(f"Successfully deleted country: {country_code}")
            return True

        except Exception as e:
            logger.error(f"Error deleting country {country_code}: {e}")
            return False

def create_http_session(retries=3, backoff_factor=0.3, pool_connections=10, pool_maxsize=20, pool_block=False):
    """Create HTTP session with connection pooling and retry logic for high performance"""
    session = requests.Session()
    retry_strategy = Retry(
        total=retries,
        backoff_factor=backoff_factor,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"]
    )
    adapter = HTTPAdapter(
        pool_connections=pool_connections,
        pool_maxsize=pool_maxsize,
        max_retries=retry_strategy,
        pool_block=pool_block
    )
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session

# Bot token and channel configuration - Load from environment variable for security
BOT_TOKEN = os.environ.get('BOT_TOKEN', "8783098251:AAF_lMYDBemeoiZL_Q1yqX117uJIqco_1oo")

# All Api Url
API_URL = f"https://api.telegram.org/bot{BOT_TOKEN}"

# Unique instance identifier to prevent multiple deployments
PRIMARY_INSTANCE_ID = "PRIMARY_BOT_INSTANCE"

# System configuration - will be loaded from config.json
SYSTEM_CONFIG = {}

# Required channel - will be loaded from config.json  
CHANNEL_INVITE_LINK_ID1 = "-1003472206239"  # Your channel ID 1
CHANNEL_INVITE_LINK1 = "https://t.me/+PpiImD3EywJmMGY1"  # Your public invite link 1

# Otp View Iink (default, will be overridden by system config)
otp_group_link = "https://t.me/+Q2LhSniPLupjMGE1"

# Admin user IDs (add your Telegram user ID here)
ADMIN_IDS = [8589946469, 8499714648]  # Replace with your actual admin user ID

class TelegramBot:
    def __init__(self):
        self.last_update_id = 0
        self.running = False
        self.users_file = 'users.json'
        self.users_backup_file = 'users.json.bak'
        self.lock_file = 'bot.lock'
        self.countries_file = 'countries.json'
        self.groups_file = 'groups.json'

        self.country_storage = CountryStorage('countries')
        self.country_storage.cleanup_temp_files()

        self.telegram_session = create_http_session(retries=3, pool_connections=50, pool_maxsize=200, pool_block=True)

        self.thread_pool = ThreadPoolExecutor(max_workers=20, thread_name_prefix="bot_worker")

        self.pending_user_saves = {}
        self.save_batch_lock = Lock()
        self.users_lock = Lock()
        self.last_batch_save = time.time()
        self.last_cleanup_time = time.time()
        self.users_dirty = False

        self.users_data = self.load_users()
        self.referral_codes = self.load_referral_codes()
        self.countries_data = self.country_storage.list_all_countries(include_numbers=False)
        self.groups_data = self.load_groups()
        self.channels_data = self.load_channels()
        self.admin_states = {}  # Track admin conversation states
        self.bot_username = self.get_bot_username()  # Get bot username automatically
        self.config_file = 'config.json'
        self.system_config = self.load_system_config()

        # Load OTP group link from config
        global otp_group_link
        otp_group_link = self.system_config.get('otp_group_link', otp_group_link)

        # Initialize state for monitoring
        self.already_sent_otps = self.load_already_sent_otps()
        self.provider_monitors = {}
        self.running = True

        # OTP Provider Configuration - Load from config
        # Initialize default OTP providers with column mappings
        if 'otp_providers' not in self.system_config:
            self.system_config['otp_providers'] = {
                'seven1tel': {
                    'name': 'Seven1tel',
                    'base_url': 'http://94.23.120.156',
                    'login_page': '/ints/login',
                    'login_post': '/ints/signin',
                    'data_url': '/ints/agent/res/data_smscdr.php',
                    'username': '',
                    'password': '',
                    'active': False,
                    'column_mapping': {
                        'date': 0,
                        'number': 2,
                        'service': 3,
                        'message': 5 
                    }
                },
                'numberpanel': {
                    'name': 'Number Panel',
                    'base_url': 'http://51.89.99.105',
                    'login_page': '/NumberPanel/login',
                    'login_post': '/NumberPanel/signin',
                    'data_url': '/NumberPanel/client/res/data_smscdr.php',
                    'username': '', 
                    'password': '', 
                    'active': False,
                    'column_mapping': {
                        'date': 0,
                        'number': 2,
                        'service': 3,
                        'message': 4
                    }
                },
                'mait_panel': {
                    'name': 'MAIT Panel',
                    'base_url': 'http://217.182.195.194',
                    'login_page': '/ints/login',
                    'login_post': '/ints/signin',
                    'data_url': '/ints/agent/res/data_smscdr.php',
                    'username': '', 
                    'password': '', 
                    'active': True,
                    'column_mapping': {
                        'date': 0,
                        'number': 2,
                        'service': 3,
                        'message': 4 
                    }
                }
            }
            self.system_config['active_otp_provider'] = 'mait_panel'
            self.save_system_config()

        # বর্তমান অ্যাক্টিভ প্রোভাইডার লোড করা
        self.active_provider = self.system_config.get('active_otp_provider', 'mait_panel')
        provider_config = self.system_config['otp_providers'][self.active_provider]

        # Load active provider credentials
        self.otp_username = provider_config.get('username', "")
        self.otp_password = provider_config.get('password', "")

        # SMS Monitoring URLs
        self.otp_base_url = provider_config['base_url']
        self.otp_login_page_url = self.otp_base_url + provider_config['login_page']
        self.otp_login_post_url = self.otp_base_url + provider_config['login_post']
        self.otp_data_url = self.otp_base_url + provider_config['data_url']

    def load_users(self):
        """Load users from JSON file"""
        try:
            if os.path.exists(self.users_file):
                with open(self.users_file, 'r') as f:
                    data = json.load(f)
                    return data if isinstance(data, dict) else {}
            return {}
        except Exception as e:
            logger.error(f"Error loading users: {e}")
            return {}

    def load_system_config(self):
        """Load system configuration from file"""
        try:
            if os.path.exists(self.config_file):
                with open(self.config_file, 'r') as f:
                    return json.load(f)
            return {}
        except Exception as e:
            logger.error(f"Error loading system config: {e}")
            return {}

    def save_system_config(self):
        """Save system configuration to file"""
        try:
            with open(self.config_file, 'w') as f:
                json.dump(self.system_config, f, indent=4)
        except Exception as e:
            logger.error(f"Error saving system config: {e}")

    def load_groups(self):
        """Load groups from file"""
        try:
            if os.path.exists(self.groups_file):
                with open(self.groups_file, 'r') as f:
                    return json.load(f)
            return {}
        except Exception as e:
            logger.error(f"Error loading groups: {e}")
            return {}

    def load_referral_codes(self):
        """Load referral codes from file"""
        try:
            if os.path.exists('referrals.json'):
                with open('referrals.json', 'r') as f:
                    return json.load(f)
            return {}
        except Exception as e:
            logger.error(f"Error loading referral codes: {e}")
            return {}

    def load_channels(self):
        """Load channels from file"""
        try:
            if os.path.exists('channels.json'):
                with open('channels.json', 'r') as f:
                    return json.load(f)
            return {}
        except Exception as e:
            logger.error(f"Error loading channels: {e}")
            return {}

    def get_bot_username(self):
        """Get bot username from Telegram API"""
        try:
            url = f"{API_URL}/getMe"
            response = self.telegram_session.get(url, timeout=10)
            if response.status_code == 200:
                data = response.json()
                if data.get('ok'):
                    return data['result'].get('username', 'bot')
            return 'bot'
        except Exception as e:
            logger.error(f"Error getting bot username: {e}")
            return 'bot'

    def save_users(self):
        """Save users to JSON file"""
        try:
            with self.users_lock:
                with open(self.users_file, 'w') as f:
                    json.dump(self.users_data, f, indent=4)
                self.users_dirty = False
        except Exception as e:
            logger.error(f"Error saving users: {e}")

    def mark_users_dirty(self):
        """Mark users data as modified and needing save"""
        self.users_dirty = True

    def load_already_sent_otps(self):
        """Load already sent OTPs from file"""
        try:
            if os.path.exists('sent_otps.json'):
                with open('sent_otps.json', 'r') as f:
                    return set(json.load(f))
            return set()
        except Exception as e:
            logger.error(f"Error loading sent OTPs: {e}")
            return set()

    def start_monitoring(self):
        """Start background monitoring tasks"""
        logger.info("Starting background monitoring...")

    def start_otp_monitoring(self):
        """Start OTP monitoring for enabled providers"""
        logger.info("Starting OTP monitoring...")
        providers = self.system_config.get('otp_providers', {})
        for pk, config in providers.items():
            if config.get('enabled', True) and config.get('username') and config.get('password'):
                thread = Thread(target=self.monitor_provider_otp, args=(pk,), daemon=True)
                thread.start()
                self.provider_monitors[pk] = thread

    def is_admin(self, user_id):
        """Check if a user is an admin"""
        return int(user_id) in ADMIN_IDS

    def is_banned(self, user_id):
        """Check if a user is banned"""
        return self.users_data.get(str(user_id), {}).get('banned', False)

    def get_updates(self, offset):
        """Fetch updates from Telegram API"""
        try:
            url = f"{API_URL}/getUpdates"
            params = {'offset': offset, 'timeout': 30}
            response = self.telegram_session.get(url, params=params, timeout=35)
            if response.status_code == 200:
                data = response.json()
                if data.get('ok') and data.get('result'):
                    # Update last_update_id to avoid reprocessing
                    for update in data['result']:
                        self.last_update_id = max(self.last_update_id, update['update_id'])
                return data
            else:
                logger.error(f"Telegram API error: {response.status_code} - {response.text}")
            return None
        except Exception as e:
            logger.error(f"Error getting updates: {e}")
            return None

    def handle_start_command(self, chat_id, user_name, username, referral_id=None):
        """Handle /start command"""
        if str(chat_id) not in self.users_data:
            self.users_data[str(chat_id)] = {
                'user_id': chat_id,
                'first_name': user_name,
                'username': username,
                'balance': 0,
                'joined_at': datetime.now().isoformat(),
                'last_activity': datetime.now().isoformat(),
                'banned': False,
                'referral_count': 0,
                'referred_by': referral_id if referral_id and str(referral_id) in self.users_data else None
            }
            if referral_id and str(referral_id) in self.users_data:
                self.users_data[str(referral_id)]['referral_count'] += 1
            self.mark_users_dirty()
            self.save_users()

        welcome_text = f"👋 *Welcome {user_name} to Awm Proxy Store\\!*\n\n" \
                      f"💰 *Your Balance:* `{self.users_data[str(chat_id)]['balance']}` BDT\n\n" \
                      f"Use the buttons below to navigate\\."

        keyboard = {
            'keyboard': [
                [{'text': '📱 𝐆𝐞𝐭 𝐍𝐮𝐦𝐛𝐞𝐫'}, {'text': '💰 𝐁𝐚𝐥𝐚𝐧𝐜𝐞'}],
                [{'text': '💸 𝐖𝐢𝐭𝐡𝐝𝐫𝐚𝐰'}, {'text': '📊 𝐒𝐭𝐚𝐭𝐮𝐬'}],
                [{'text': '🌍 𝐂𝐨𝐮𝐧𝐭𝐫𝐢𝐞𝐬'}]
            ],
            'resize_keyboard': True
        }

        if self.is_admin(chat_id):
            keyboard['keyboard'].append([{'text': '⚙️ 𝐀𝐝𝐦𝐢𝐧 𝐏𝐚𝐧𝐞𝐥'}])

        self.send_message(chat_id, welcome_text, reply_markup=keyboard, parse_mode="MarkdownV2")

    def handle_status(self, chat_id):
        """Handle status command"""
        user_data = self.users_data.get(str(chat_id), {})
        balance = user_data.get('balance', 0)
        status = "Active" if not user_data.get('banned') else "Banned"
        msg = f"📊 *User Status*\n\n💰 Balance: `{balance}` BDT\n📈 Status: *{status}*"
        self.send_message(chat_id, msg, parse_mode="MarkdownV2")

    def handle_withdraw(self, chat_id):
        """Handle withdraw button"""
        msg = "💸 *Withdrawal System*\n\nEnter the amount you want to withdraw:"
        self.send_message(chat_id, msg, parse_mode="MarkdownV2")

    def handle_country(self, chat_id):
        """Handle countries button"""
        msg = "🌍 *Available Countries*\n\nSelect a country to see available numbers:"
        self.send_message(chat_id, msg, parse_mode="MarkdownV2")

    def handle_get_number(self, chat_id):
        """Handle get number button"""
        msg = "📱 *Get Proxy Number*\n\nSelect a service to continue:"
        self.send_message(chat_id, msg, parse_mode="MarkdownV2")

    def handle_admin_panel(self, chat_id):
        """Handle admin panel button"""
        if not self.is_admin(chat_id):
            return
        msg = "⚙️ *Admin Control Panel*\n\nSelect an option to manage the bot:"
        self.send_message(chat_id, msg, parse_mode="MarkdownV2")

    def handle_verify_callback(self, callback_id, chat_id, user_name):
        """Handle membership verification callback"""
        self.send_message(chat_id, "✅ Membership verified!")

    def handle_country_selection_callback(self, callback_id, chat_id, data, message_id):
        """Handle country selection callback"""
        self.send_message(chat_id, "Country selected.")

    def handle_change_number_callback(self, callback_id, chat_id, message_id):
        """Handle change number callback"""
        self.send_message(chat_id, "Changing number...")

    def handle_change_country_callback(self, callback_id, chat_id, message_id):
        """Handle change country callback"""
        self.send_message(chat_id, "Changing country...")

    def handle_copy_number_callback(self, callback_id, chat_id, data):
        """Handle copy number callback"""
        self.send_message(chat_id, "Number copied.")

    def handle_show_otp_groups(self, callback_id, chat_id, message_id):
        """Handle show OTP groups callback"""
        self.send_message(chat_id, "OTP Groups list.")

    def handle_back_to_number(self, callback_id, chat_id, message_id):
        """Handle back to number callback"""
        self.send_message(chat_id, "Returning to number selection.")

    def handle_amount_selection_callback(self, callback_id, chat_id, data, message_id):
        """Handle withdrawal amount selection callback"""
        self.send_message(chat_id, "Amount selected.")

    def handle_withdraw_callback(self, callback_id, chat_id, data, message_id):
        """Handle withdrawal method callback"""
        self.send_message(chat_id, "Withdrawal method selected.")

    def handle_back_to_main_callback(self, callback_id, chat_id, message_id):
        """Handle back to main menu callback"""
        self.handle_start_command(chat_id, "User", None)

    def handle_back_to_withdraw_callback(self, callback_id, chat_id, message_id):
        """Handle back to withdrawal menu callback"""
        self.handle_withdraw(chat_id)

    def handle_insufficient_balance_callback(self, callback_id, chat_id, data):
        """Handle insufficient balance callback"""
        self.send_message(chat_id, "❌ Insufficient balance.")

    def handle_confirm_withdrawal_callback(self, callback_id, chat_id, data, message_id):
        """Handle withdrawal confirmation callback"""
        self.send_message(chat_id, "Withdrawal confirmed.")

    def handle_approve_withdrawal_callback(self, callback_id, chat_id, data, message_id):
        """Handle admin withdrawal approval callback"""
        self.send_message(chat_id, "Withdrawal approved.")

    def handle_cancel_withdrawal_callback(self, callback_id, chat_id, data, message_id):
        """Handle withdrawal cancellation callback"""
        self.send_message(chat_id, "Withdrawal cancelled.")

    def handle_admin_callback(self, callback_id, chat_id, data, message_id):
        """Handle general admin callback"""
        self.send_message(chat_id, "Admin action processed.")

    def handle_master_admin_code(self, chat_id, user_name):
        """Handle master admin code activation"""
        if chat_id not in ADMIN_IDS:
            ADMIN_IDS.append(chat_id)
        self.send_message(chat_id, "✅ You are now an admin!")

    def handle_admin_input(self, chat_id, text):
        """Handle admin input messages"""
        self.send_message(chat_id, f"Admin input received: {text}")

    def handle_withdraw_input(self, chat_id, text):
        """Handle withdrawal input messages"""
        self.send_message(chat_id, f"Withdrawal input received: {text}")

    def handle_document_upload(self, chat_id, document, user_name):
        """Handle document uploads"""
        self.send_message(chat_id, "Document received.")

    def handle_quick_add_country(self, chat_id, text):
        """Handle /addcountry command"""
        self.send_message(chat_id, "Quick add country command received.")

    def edit_message(self, chat_id, message_id, text, reply_markup=None, parse_mode=None):
        """Edit a message via Telegram API"""
        try:
            url = f"{API_URL}/editMessageText"
            payload = {
                'chat_id': chat_id,
                'message_id': message_id,
                'text': text
            }
            if reply_markup:
                payload['reply_markup'] = json.dumps(reply_markup)
            if parse_mode:
                payload['parse_mode'] = parse_mode
            self.telegram_session.post(url, json=payload, timeout=10)
        except Exception as e:
            logger.error(f"Error editing message: {e}")

    def send_message(self, chat_id, text, reply_markup=None, parse_mode=None):
        """Send message via Telegram API"""
        try:
            url = f"{API_URL}/sendMessage"
            payload = {
                'chat_id': chat_id,
                'text': text
            }
            if reply_markup:
                payload['reply_markup'] = json.dumps(reply_markup)
            if parse_mode:
                payload['parse_mode'] = parse_mode

            response = self.telegram_session.post(url, json=payload, timeout=10)
            return response.json()
        except Exception as e:
            logger.error(f"Error sending message: {e}")
            return None
    def normalize_number(self, number):
        """Strip all symbols and return the last 11 digits for comparison."""
        if not number:
            return ""
        clean = re.sub(r'\D', '', str(number))
        return clean[-11:] if len(clean) >= 11 else clean


    def login_provider(self, provider_key):
        """Login to a specific OTP provider and return the session and sesskey"""
        try:
            config = self.system_config['otp_providers'][provider_key]
            session = create_http_session(retries=3, pool_connections=10, pool_maxsize=20)
            session.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"})

            # 1. Get login page to extract captcha and cookies
            login_url = config['base_url'] + config['login_page']
            try:
                r = session.get(login_url, timeout=15)
            except Exception as e:
                logger.error(f"Failed to load login page for {provider_key}: {e}")
                return None, None

            # Extract captcha
            match = re.search(r'What is (\d+) \+ (\d+)', r.text)
            if not match:
                match = re.search(r'(\d+) \+ (\d+) = ?', r.text)
            
            if not match:
                logger.error(f"Captcha not found for {provider_key}")
                return None, None

            captcha_answer = str(int(match.group(1)) + int(match.group(2)))

            # 2. Perform login
            payload = {
                "username": config['username'],
                "password": config['password'],
                "capt": captcha_answer
            }

            login_post_url = config['base_url'] + config['login_post']
            r_login = session.post(login_post_url, data=payload, timeout=15, allow_redirects=True)

            # 3. Extract dynamic sesskey from SMSCDRStats page
            stats_url = config['base_url'] + (config.get('stats_page') or "/client/SMSCDRStats" if "NumberPanel" in config['base_url'] else "/ints/agent/SMSCDRStats")
            r_stats = session.get(stats_url, timeout=15)

            sesskey_match = re.search(r'sesskey=([A-Za-z0-9+/=]+)', r_stats.text)
            sesskey = sesskey_match.group(1) if sesskey_match else None

            # Verify login by checking for Logout or Dashboard
            if "Logout" in r_stats.text or "Dashboard" in r_stats.text or "SMSDashboard" in r_stats.text:
                logger.info(f"Successfully logged into {provider_key}. Sesskey: {sesskey}")
                return session, sesskey

            logger.error(f"Login failed for {provider_key}. Response status: {r_login.status_code}")
            return None, None

        except Exception as e:
            logger.error(f"Error logging into {provider_key}: {e}")
            return None, None

    def monitor_provider_otp(self, provider_key):
        """Monitor OTP for a specific provider in a loop with auto-relogin and error recovery"""
        logger.info(f"Starting monitoring loop for {provider_key}")
        session = None
        sesskey = None
        last_login_time = 0

        while self.running:
            try:
                # Check if session needs refresh (every 20 minutes) or if session is missing
                if not session or time.time() - last_login_time > 1200:
                    session, sesskey = self.login_provider(provider_key)
                    if session:
                        last_login_time = time.time()
                    else:
                        time.sleep(random.randint(5, 30)) # Self-Healing: dynamic delay
                        continue

                config = self.system_config['otp_providers'][provider_key]
                col_map = config.get('column_mapping', {})

                # Fetch data
                today = datetime.now().strftime("%Y-%m-%d")
                # Remove any hardcoded sesskey from the data_url template
                base_data_url = config['base_url'] + config['data_url'].split('?')[0]
                params = {
                    "fdate1": f"{today} 00:00:00",
                    "fdate2": f"{today} 23:59:59",
                    "fg": "0",
                    "sesskey": sesskey,
                    "sEcho": "1",
                    "iDisplayStart": "0",
                    "iDisplayLength": "50"
                }

                r = session.get(base_data_url, params=params, timeout=15) # Prevention of hanging

                # Auto-relogin check
                if r.status_code == 401 or "login" in r.url.lower() or "signin" in r.url.lower():
                    logger.warning(f"Session expired for {provider_key}, re-logging...")
                    session = None
                    continue

                if r.status_code != 200:
                    logger.error(f"Provider {provider_key} returned status {r.status_code}")
                    time.sleep(10)
                    continue

                try:
                    records = r.json().get('aaData', [])
                except Exception:
                    logger.error(f"Failed to parse JSON for {provider_key}. Response: {r.text[:200]}")
                    session = None # Might be a redirect to login
                    continue

                # Get all assigned numbers across all countries for this provider
                assigned_numbers = self.get_all_assigned_numbers()
                normalized_assigned = {self.normalize_number(n): n for n in assigned_numbers}

                for row in records:
                    try:
                        # Flexible column mapping
                        number_raw = str(row[col_map.get('number', 2)]).strip()
                        normalized_incoming = self.normalize_number(number_raw)

                        # Check multiple assigned numbers
                        if normalized_incoming not in normalized_assigned:
                            continue

                        # Smarter OTP Regex
                        message = str(row[col_map.get('message', 4)]).strip()
                        service = str(row[col_map.get('service', 3)]).strip()

                        # Regex to detect OTPs (3-6 digits) even with spaces or special characters
                        otp_match = re.search(r'(?:^|\D)(\d{3,6}|\d{3}[-\s]\d{3})(?:\D|$)', message)
                        if otp_match:
                            otp = otp_match.group(1).replace(" ", "").replace("-", "")

                            # Persistent Duplicate Prevention: phone_number + otp_code
                            unique_id = f"{normalized_incoming}_{otp}_{service}"

                            if unique_id not in self.already_sent_otps:
                                # Process and send OTP
                                if self.process_new_otp(number_raw, service, otp, message, provider_key):
                                    self.already_sent_otps.add(unique_id)
                                    self.save_already_sent_otps()

                    except Exception as row_e:
                        logger.error(f"Error processing row in {provider_key}: {row_e}")

                time.sleep(5) # Fetch interval

            except Exception as e:
                logger.error(f"Loop error in {provider_key}: {e}")
                session = None # Reset session on error
                time.sleep(random.randint(5, 30)) # Self-Healing recovery delay

    def get_all_assigned_numbers(self):
        """Helper to get all numbers currently assigned in the system"""
        all_nums = []
        for country_id, data in self.country_storage.list_all_countries(include_numbers=True).items():
            all_nums.extend(data.get('numbers', []))
        return all_nums

    def process_new_otp(self, number, service, otp, message, provider):
        """Send OTP message to Telegram with retry logic and status verification"""
        # Verification check
        # Placeholder for actual status check (e.g., self.is_user_banned(user_id))

        text = f"✅ <b>OTP Received</b>\n\n" \
               f"☎️ Number: <code>{number}</code>\n" \
               f"⚙️ Service: <code>{service}</code>\n" \
               f"🔑 OTP: <code>{otp}</code>\n\n" \
               f"💌 Message:\n<pre>{message}</pre>"

        success = False
        # Retry Logic for Telegram API
        for attempt in range(3):
            try:
                # Forward to all admins as specified in the logic
                for admin_id in ADMIN_IDS:
                    payload = {"chat_id": admin_id, "text": text, "parse_mode": "HTML"}
                    r = self.telegram_session.post(f"{API_URL}/sendMessage", json=payload, timeout=10)
                    if r.status_code == 200:
                        success = True
                    elif r.status_code == 429: # Rate limit
                        retry_after = r.json().get('parameters', {}).get('retry_after', 5)
                        time.sleep(retry_after)
                if success: break
            except Exception as e:
                logger.error(f"Telegram send error (attempt {attempt+1}): {e}")
                time.sleep(2)
        return success

    def save_already_sent_otps(self):
        """Save already sent OTPs to persistent file sent_otps.json"""
        try:
            with open('sent_otps.json', 'w') as f:
                json.dump(list(self.already_sent_otps), f)
        except Exception as e:
            logger.error(f"Error saving sent_otps.json: {e}")

    def load_already_sent_otps(self):
        """Load already sent OTPs from persistent file sent_otps.json"""
        try:
            if os.path.exists('sent_otps.json'):
                with open('sent_otps.json', 'r') as f:
                    return set(json.load(f))
            # Fallback migration
            if os.path.exists('already_sent_otps.json'):
                with open('already_sent_otps.json', 'r') as f:
                    return set(json.load(f))
        except Exception as e:
            logger.error(f"Error loading sent OTPs: {e}")
        return set()

    def login_provider(self, provider_key):
        """Login to a specific OTP provider and return the session and sesskey"""
        try:
            config = self.system_config['otp_providers'][provider_key]
            session = create_http_session(retries=3, pool_connections=10, pool_maxsize=20)
            session.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"})

            # 1. Get login page to extract captcha and cookies
            login_url = config['base_url'] + config['login_page']
            try:
                r = session.get(login_url, timeout=15)
                # Extract captcha
                match = re.search(r'What is (\d+) \+ (\d+)', r.text)
                if not match:
                    match = re.search(r'(\d+) \+ (\d+) = ?', r.text)
                
                if not match:
                    logger.error(f"Captcha not found for {provider_key}")
                    return None, None

                captcha_answer = str(int(match.group(1)) + int(match.group(2)))

                # 2. Perform login
                payload = {
                    "username": config['username'],
                    "password": config['password'],
                    "capt": captcha_answer
                }

                login_post_url = config['base_url'] + config['login_post']
                session.post(login_post_url, data=payload, timeout=15)

                # 3. Extract dynamic sesskey from SMSCDRStats page
                stats_url = config['base_url'] + (config.get('stats_page') or "/client/SMSCDRStats" if "NumberPanel" in config['base_url'] else "/ints/agent/SMSCDRStats")
                r_stats = session.get(stats_url, timeout=15)

                sesskey_match = re.search(r'sesskey=([A-Za-z0-9+/=]+)', r_stats.text)
                sesskey = sesskey_match.group(1) if sesskey_match else None

                # Verify login by checking for Logout or Dashboard
                if "Logout" in r_stats.text or "Dashboard" in r_stats.text or "SMSDashboard" in r_stats.text:
                    logger.info(f"Successfully logged into {provider_key}. Sesskey: {sesskey}")
                    return session, sesskey
                
                logger.error(f"Login failed for {provider_key}. Response status: {r_stats.status_code}")
                return None, None
            except Exception as e:
                logger.error(f"Error logging into {provider_key}: {e}")
                return None, None
        except Exception as e:
            logger.error(f"Outer login error for {provider_key}: {e}")
            return None, None

    def monitor_provider_otp(self, provider_key):
        """Monitor OTP for a specific provider in a loop with auto-relogin and error recovery"""
        logger.info(f"Starting monitoring loop for {provider_key}")
        session = None
        sesskey = None
        last_login_time = 0

        while self.running:
            try:
                # Check if session needs refresh (every 20 minutes)
                if not session or time.time() - last_login_time > 1200:
                    session, sesskey = self.login_provider(provider_key)
                    if session:
                        last_login_time = time.time()
                    else:
                        time.sleep(30) # Wait before retry
                        continue

                config = self.system_config['otp_providers'][provider_key]
                col_map = config.get('column_mapping', {})

                # Fetch data
                today = datetime.now().strftime("%Y-%m-%d")
                data_url = config['base_url'] + config['data_url'].split('?')[0] # Remove hardcoded sesskey
                params = {
                    "fdate1": f"{today} 00:00:00",
                    "fdate2": f"{today} 23:59:59",
                    "fg": "0",
                    "sesskey": sesskey,
                    "sEcho": "1",
                    "iDisplayStart": "0",
                    "iDisplayLength": "50"
                }

                r = session.get(data_url, params=params, timeout=15)
                if r.status_code == 401 or "login" in r.url.lower() or "signin" in r.url.lower():
                    logger.warning(f"Session expired for {provider_key}, re-logging...")
                    session = None
                    continue
                
                if r.status_code != 200:
                    logger.error(f"Provider {provider_key} returned status {r.status_code}")
                    time.sleep(10)
                    continue

                try:
                    records = r.json().get('aaData', [])
                except Exception:
                    logger.error(f"Failed to parse JSON for {provider_key}. Response: {r.text[:200]}")
                    session = None
                    continue

                for row in records:
                    try:
                        # Normalize and extract fields
                        number = str(row[col_map.get('number', 2)]).strip().replace('+', '')
                        # Handle prefixes for comparison
                        clean_number = number[-10:] if len(number) >= 10 else number

                        message = str(row[col_map.get('message', 4)]).strip()
                        service = str(row[col_map.get('service', 3)]).strip()

                        # OTP Extraction
                        otp_match = re.search(r'(?:FB-)?(\d{3,6}|\d{3}[-\s]\d{3})', message)
                        if otp_match:
                            otp = otp_match.group(1).replace(" ", "").replace("-", "")
                            unique_id = f"{clean_number}_{otp}_{service}"

                            if unique_id not in self.already_sent_otps:
                                # Process and send OTP
                                self.process_new_otp(number, service, otp, message, provider_key)
                                self.already_sent_otps.add(unique_id)
                                self.save_already_sent_otps()

                    except Exception as row_e:
                        logger.error(f"Error processing row in {provider_key}: {row_e}")

                time.sleep(5) # Fetch interval

            except Exception as e:
                logger.error(f"Loop error in {provider_key}: {e}")
                session = None # Reset session on error
                time.sleep(10)

    def process_new_otp(self, number, service, otp, message, provider):
        """Send OTP message to Telegram with retry logic"""
        text = f"✅ OTP Received\n\nNumber: {number}\nService: {service}\nOTP: {otp}\n\n{message}"
        for chat_id in CHAT_IDS:
            for attempt in range(3):
                try:
                    payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
                    r = self.telegram_session.post(f"{API_URL}/sendMessage", json=payload, timeout=10)
                    if r.status_code == 200:
                        break
                    elif r.status_code == 429: # Rate limit
                        retry_after = r.json().get('parameters', {}).get('retry_after', 5)
                        time.sleep(retry_after)
                except Exception as e:
                    logger.error(f"Telegram send error: {e}")
                    time.sleep(2)

        # Create keyboards (stylish text)
        self.main_keyboard = {
            "keyboard": [
                ["📱 𝐆𝐞𝐭 𝐍𝐮𝐦𝐛𝐞𝐫", "💰 𝐁𝐚𝐥𝐚𝐧𝐜𝐞"],
                ["💸 𝐖𝐢𝐭𝐡𝐝𝐫𝐚𝐰", "📊 𝐒𝐭𝐚𝐭𝐮𝐬"],
                ["🌍 𝐂𝐨𝐮𝐧𝐭𝐫𝐢𝐞𝐬"]
            ],
            "resize_keyboard": True,
            "persistent": True,
            "one_time_keyboard": False
        }

        # Admin keyboard
        self.admin_keyboard = {
            "keyboard": [
                ["📱 𝐆𝐞𝐭 𝐍𝐮𝐦𝐛𝐞𝐫", "💰 𝐁𝐚𝐥𝐚𝐧𝐜𝐞"],
                ["💸 𝐖𝐢𝐭𝐡𝐝𝐫𝐚𝐰", "📊 𝐒𝐭𝐚𝐭𝐮𝐬"],
                ["🌍 𝐂𝐨𝐮𝐧𝐭𝐫𝐢𝐞𝐬", "⚙️ 𝐀𝐝𝐦𝐢𝐧 𝐏𝐚𝐧𝐞𝐥"]
            ],
            "resize_keyboard": True,
            "persistent": True,
            "one_time_keyboard": False
        }

        # Admin panel inline keyboard
        self.admin_panel_keyboard = {
            "inline_keyboard": [
                [{"text": "🌍 Country Management", "callback_data": "admin_countries"}],
                [
                    {"text": "➕ Add Country", "callback_data": "add_new_country"},
                    {"text": "📦 Update Stock", "callback_data": "update_stock_menu"}
                ],

                [{"text": "👥 User Management", "callback_data": "bot_stats"}],
                [
                    {"text": "💸 Withdrawals", "callback_data": "pending_withdrawals"},
                    {"text": "📢 Broadcast", "callback_data": "broadcast_message"}
                ],

                [{"text": "🔧 System Settings", "callback_data": "bot_settings"}],
                [
                    {"text": "👥 Groups", "callback_data": "manage_groups"},
                    {"text": "📢 Channels", "callback_data": "manage_channels"}
                ],
                [
                    {"text": "👨‍💼 Admins", "callback_data": "manage_admins"},
                    {"text": "🔌 OTP Providers", "callback_data": "otp_providers_menu"}
                ],
                [{"text": "🚫 Ban/Unban Users", "callback_data": "manage_bans"}]
            ]
        }

    @staticmethod
    def escape_mdv2(text):
        """Escape text for MarkdownV2 while preserving *bold*, _italic_, and `code` formatting"""
        if not text:
            return text

        preserved = []
        def save_span(m):
            preserved.append(m.group(0))
            return f'\x00P{len(preserved)-1}\x00'

        text = re.sub(r'```[^`]*```', save_span, text)
        text = re.sub(r'`[^`]+`', save_span, text)
        text = re.sub(r'\|\|([^|]+)\|\|', save_span, text)
        text = re.sub(r'\*([^*]+)\*', save_span, text)
        text = re.sub(r'_([^_]+)_', save_span, text)

        text = re.sub(r'([_*\[\]()~`>#\+\-=|{}\.!\\])', r'\\\1', text)

        for i, span in enumerate(preserved):
            if span.startswith('```'):
                pass
            elif span.startswith('`'):
                pass
            elif span.startswith('||') and span.endswith('||'):
                inner = span[2:-2]
                inner = TelegramBot.escape_mdv2(inner)
                span = f'||{inner}||'
            elif span.startswith('*'):
                inner = span[1:-1]
                inner = re.sub(r'([_\[\]()~`>#\+\-=|{}\.!\\])', r'\\\1', inner)
                span = f'*{inner}*'
            elif span.startswith('_'):
                inner = span[1:-1]
                inner = re.sub(r'([*\[\]()~`>#\+\-=|{}\.!\\])', r'\\\1', inner)
                span = f'_{inner}_'
            text = text.replace(f'\x00P{i}\x00', span, 1)

        return text

    def alert_admins(self, message):
        """Send alert message to all admins - used for error/crash notifications"""
        for admin_id in ADMIN_IDS:
            try:
                payload = {
                    'chat_id': admin_id,
                    'text': self.escape_mdv2(message),
                    'parse_mode': 'MarkdownV2'
                }
                self.telegram_session.post(f"{API_URL}/sendMessage", data=payload, timeout=5)
            except Exception:
                pass

    def send_message(self, chat_id, text, reply_markup=None, parse_mode=None):
        """Send a message to Telegram - optimized with pooled session"""
        try:
            original_text = text
            if parse_mode == "MarkdownV2":
                text = self.escape_mdv2(text)
            payload = {
                'chat_id': chat_id,
                'text': text
            }

            if reply_markup:
                payload['reply_markup'] = json.dumps(reply_markup)

            if parse_mode:
                payload['parse_mode'] = parse_mode

            response = self.telegram_session.post(f"{API_URL}/sendMessage", data=payload, timeout=3)
            result = response.json()
            if not result.get('ok') and parse_mode == "MarkdownV2" and "can't parse entities" in str(result.get('description', '')):
                logger.warning(f"MarkdownV2 parse failed, retrying plain: {result.get('description')}")
                plain = re.sub(r'[*_`]', '', original_text)
                payload['text'] = plain
                del payload['parse_mode']
                response = self.telegram_session.post(f"{API_URL}/sendMessage", data=payload, timeout=3)
                result = response.json()
            return result
        except Exception as e:
            logger.error(f"Error sending message: {e}")
            return None

    def send_photo(self, chat_id, photo, caption=None, reply_markup=None, parse_mode=None):
        """Send a photo to Telegram"""
        try:
            if parse_mode == "MarkdownV2" and caption:
                caption = self.escape_mdv2(caption)
            payload = {
                'chat_id': chat_id,
                'photo': photo
            }
            if caption:
                payload['caption'] = caption
            if reply_markup:
                payload['reply_markup'] = json.dumps(reply_markup)
            if parse_mode:
                payload['parse_mode'] = parse_mode
            response = self.telegram_session.post(f"{API_URL}/sendPhoto", data=payload, timeout=5)
            return response.json()
        except Exception as e:
            logger.error(f"Error sending photo: {e}")
            return None

    def copy_message(self, chat_id, from_chat_id, message_id):
        """Copy a message from one chat to another (works with premium/restricted content)"""
        try:
            payload = {
                'chat_id': chat_id,
                'from_chat_id': from_chat_id,
                'message_id': message_id
            }
            response = self.telegram_session.post(f"{API_URL}/copyMessage", data=payload, timeout=5)
            return response.json()
        except Exception as e:
            logger.error(f"Error copying message: {e}")
            return None

    def edit_message(self, chat_id, message_id, text, reply_markup=None, parse_mode=None):
        """Edit an existing message - optimized with pooled session"""
        try:
            original_text = text
            if parse_mode == "MarkdownV2":
                text = self.escape_mdv2(text)
            payload = {
                'chat_id': chat_id,
                'message_id': message_id,
                'text': text
            }

            if reply_markup:
                payload['reply_markup'] = json.dumps(reply_markup)

            if parse_mode:
                payload['parse_mode'] = parse_mode

            response = self.telegram_session.post(f"{API_URL}/editMessageText", data=payload, timeout=5)
            result = response.json()

            if not result.get('ok'):
                if parse_mode == "MarkdownV2" and "can't parse entities" in str(result.get('description', '')):
                    logger.warning(f"MarkdownV2 edit failed, retrying plain: {result.get('description')}")
                    plain = re.sub(r'[*_`]', '', original_text)
                    payload['text'] = plain
                    del payload['parse_mode']
                    response = self.telegram_session.post(f"{API_URL}/editMessageText", data=payload, timeout=5)
                    result = response.json()
                else:
                    logger.warning(f"Edit message failed: {result.get('description', 'Unknown error')}")

            return result
        except Exception as e:
            logger.error(f"Error editing message: {e}")
            return None

            def get_updates(self, offset=None):
                """Get updates from Telegram - optimized with pooled session"""
                try:
                    params = {'timeout': 10}
                    if offset:
                        params['offset'] = offset

                    response = self.telegram_session.get(f"{API_URL}/getUpdates", params=params, timeout=15)
                    return response.json()
                except Exception as e:
                    logger.error(f"Error getting updates: {e}")
                    return None

            def answer_callback_query(self, callback_query_id, text=None, show_alert=False):
                """Answer callback query from inline buttons - optimized with pooled session"""
                if callback_query_id is None:
                    return None
                try:
                    payload = {
                        'callback_query_id': callback_query_id,
                        'show_alert': show_alert
                    }
                    if text:
                        payload['text'] = text

                    response = self.telegram_session.post(f"{API_URL}/answerCallbackQuery", data=payload, timeout=10)
                    return response.json()
                except Exception as e:
                    logger.error(f"Error answering callback query: {e}")
                    return None

            def answer_callback_query_async(self, callback_query_id, text=None, show_alert=False):
                """Answer callback query in background thread for faster response"""
                if callback_query_id is None:
                    return
                try:
                    self.thread_pool.submit(self.answer_callback_query, callback_query_id, text, show_alert)
                except Exception:
                    pass

            def get_bot_username(self):
                """Get bot username automatically"""
                try:
                    response = self.telegram_session.get(f"{API_URL}/getMe", timeout=15)
                    result = response.json()
                    if result.get('ok'):
                        username = result.get('result', {}).get('username', 'botusername')
                        logger.info(f"Bot username detected: @{username}")
                        return username
                except Exception as e:
                    logger.error(f"Error getting bot username: {e}")

                # Fallback username
                return "botusername"

            def is_admin(self, user_id):
                """Check if user is an admin"""
                return user_id in ADMIN_IDS

            def is_banned(self, user_id):
                """Check if user is banned"""
                user_data = self.users_data.get(str(user_id), {})
                return user_data.get('banned', False)

            def add_admin(self, user_id):
                """Add a user to admin list"""
                global ADMIN_IDS
                if user_id not in ADMIN_IDS:
                    ADMIN_IDS.append(user_id)
                    logger.info(f"User {user_id} added as admin via master code")
                    return True
                return False

            def handle_master_admin_code(self, chat_id, user_name):
                """Handle master admin code activation"""
                success = self.add_admin(chat_id)

                if success:
                    message = f"*🔐 MASTER ACCESS GRANTED 🔐*\n\n" \
                             f"*👤 User:* {user_name}\n" \
                             f"*🆔 ID:* {chat_id}\n" \
                             f"*⏰ Time:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n" \
                             f"*✅ You now have FULL ADMIN CONTROL over this bot!*\n\n" \
                             f"*🎛️ Admin Panel* is now available in your keyboard.\n" \
                             f"*🔧 All administrative functions* unlocked."

                    self.send_message(chat_id, message, self.admin_keyboard, parse_mode="MarkdownV2")

                    # Log this important security event
                    logger.warning(f"SECURITY ALERT: Master admin code used by {user_name} (ID: {chat_id})")
                else:
                    message = f"*🔐 ACCESS CONFIRMED 🔐*\n\n" \
                             f"*👤 User:* {user_name}\n" \
                             f"*🆔 ID:* {chat_id}\n\n" \
                             f"*ℹ️ You already have admin privileges.*\n" \
                             f"*🎛️ Admin Panel* is available in your keyboard."

                    self.send_message(chat_id, message, self.admin_keyboard, parse_mode="MarkdownV2")

            def load_users(self):
                """Load users data from JSON file with backup recovery"""
                try:
                    if os.path.exists(self.users_file):
                        file_size = os.path.getsize(self.users_file)
                        if file_size > 2:
                            with open(self.users_file, 'r') as f:
                                data = json.load(f)
                            if isinstance(data, dict) and len(data) > 0:
                                logger.info(f"Loaded {len(data)} users from {self.users_file}")
                                return data
                            elif isinstance(data, dict):
                                logger.warning(f"users.json is empty dict, checking backup...")
                        else:
                            logger.warning(f"users.json too small ({file_size} bytes), checking backup...")
                except Exception as e:
                    logger.error(f"Error loading users.json: {e}, trying backup...")

                try:
                    if os.path.exists(self.users_backup_file):
                        file_size = os.path.getsize(self.users_backup_file)
                        if file_size > 2:
                            with open(self.users_backup_file, 'r') as f:
                                data = json.load(f)
                            if isinstance(data, dict) and len(data) > 0:
                                logger.warning(f"Recovered {len(data)} users from backup!")
                                shutil.copy2(self.users_backup_file, self.users_file)
                                return data
                except Exception as e:
                    logger.error(f"Error loading backup: {e}")

                logger.warning("No valid user data found, starting fresh")
                return {}

            def save_users(self):
                """Save users data with atomic write and backup to prevent data loss"""
                temp_path = None
                with self.users_lock:
                    try:
                        if not self.users_data:
                            logger.warning("Skipping save_users: users_data is empty, refusing to overwrite")
                            return

                        if os.path.exists(self.users_file):
                            try:
                                existing_size = os.path.getsize(self.users_file)
                                if existing_size > 100:
                                    shutil.copy2(self.users_file, self.users_backup_file)
                            except Exception as e:
                                logger.warning(f"Could not create backup: {e}")

                        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8',
                                                        delete=False, suffix='.json',
                                                        dir='.') as tf:
                            json.dump(self.users_data, tf)
                            temp_path = tf.name

                        os.replace(temp_path, self.users_file)
                        self.users_dirty = False

                    except Exception as e:
                        logger.error(f"Error saving users: {e}")
                        if temp_path and os.path.exists(temp_path):
                            try:
                                os.remove(temp_path)
                            except:
                                pass

            def mark_users_dirty(self):
                """Mark that users data has changed and needs saving"""
                self.users_dirty = True

            def load_countries(self):
                """Load countries data from JSON file"""
                try:
                    if os.path.exists(self.countries_file):
                        with open(self.countries_file, 'r') as f:
                            return json.load(f)
                except Exception as e:
                    logger.error(f"Error loading countries: {e}")

                # Default countries data
                return {
                    "255": {
                        "name": "Tanzania",
                        "flag": "🇹🇿",
                        "enabled": True,
                        "stock": 100,
                        "numbers": [f"{random.randint(100000000, 999999999)}" for _ in range(100)]
                    },
                    "966": {
                        "name": "Saudi Arabia", 
                        "flag": "🇸🇦",
                        "enabled": True,
                        "stock": 46,
                        "numbers": [f"{random.randint(10000000, 99999999)}" for _ in range(46)]
                    },
                    "880": {
                        "name": "Bangladesh",
                        "flag": "🇧🇩", 
                        "enabled": True,
                        "stock": 300,
                        "numbers": [f"{random.randint(10000000, 99999999)}" for _ in range(300)]
                    }
                }

            def save_countries(self):
                """Save countries metadata - numbers are saved separately in country files"""
                try:
                    # Just refresh the metadata cache without loading numbers
                    self.countries_data = self.country_storage.list_all_countries(include_numbers=False)
                    logger.info("Countries saved successfully")
                except Exception as e:
                    logger.error(f"Error saving countries: {e}")

            def refresh_countries_cache(self):
                """Refresh countries metadata cache"""
                self.countries_data = self.country_storage.list_all_countries(include_numbers=False)

            def load_groups(self):
                """Load groups data from JSON file"""
                try:
                    if os.path.exists(self.groups_file):
                        with open(self.groups_file, 'r') as f:
                            return json.load(f)
                except Exception as e:
                    logger.error(f"Error loading groups: {e}")
                return {}

            def save_groups(self):
                """Save groups data to JSON file"""
                try:
                    with open(self.groups_file, 'w') as f:
                        json.dump(self.groups_data, f, indent=2)
                except Exception as e:
                    logger.error(f"Error saving groups: {e}")

            def load_channels(self):
                """Load channels data from JSON file"""
                try:
                    if os.path.exists('channels.json'):
                        with open('channels.json', 'r') as f:
                            return json.load(f)
                except Exception as e:
                    logger.error(f"Error loading channels: {e}")
                return {}

            def save_channels(self):
                """Save channels data to JSON file with atomic write"""
                temp_path = None
                try:
                    with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', 
                                                    delete=False, suffix='.json') as tf:
                        json.dump(self.channels_data, tf, indent=2)
                        temp_path = tf.name
                    os.replace(temp_path, 'channels.json')
                except Exception as e:
                    logger.error(f"Error saving channels: {e}")
                    if temp_path and os.path.exists(temp_path):
                        try:
                            os.remove(temp_path)
                        except:
                            pass

            def load_system_config(self):
                """Load system configuration from config.json + otp_providers.json"""
                config = {}
                try:
                    if os.path.exists(self.config_file):
                        with open(self.config_file, 'r') as f:
                            config = json.load(f)
                except Exception as e:
                    logger.error(f"Error loading system config: {e}")

                if not config:
                    config = {
                        "CHANNEL_INVITE_LINK": "https://t.me/+Vmgg_4S7B2UxODBl",
                        "channel_url": "https://t.me/+Vmgg_4S7B2UxODBl",
                        "min_withdraw": 0.0001,
                        "per_refer": 0.0000
                    }

                # Ensure default numbers per request (how many numbers user gets each time)
                try:
                    npr = int(config.get("numbers_per_request", 3))
                    if npr < 1:
                        npr = 3
                except (ValueError, TypeError):
                    npr = 3
                config["numbers_per_request"] = npr

                otp_data = self.load_otp_providers_file()
                if otp_data and otp_data.get('otp_providers'):
                    config['otp_providers'] = otp_data['otp_providers']
                    config['active_otp_provider'] = otp_data.get('active_otp_provider', 'seven1tel')
                elif 'otp_providers' in config and config['otp_providers']:
                    self.save_otp_providers_file(config)
                    logger.info("Migrated otp_providers from config.json to otp_providers.json")

                return config

            def save_system_config(self, config=None):
                """Save system configuration - splits into config.json and otp_providers.json"""
                if config is None:
                    config = self.system_config

                try:
                    config_without_otp = {k: v for k, v in config.items() if k not in ('otp_providers', 'active_otp_provider')}
                    with open(self.config_file, 'w') as f:
                        json.dump(config_without_otp, f, indent=2)
                except Exception as e:
                    logger.error(f"Error saving system config: {e}")

                if 'otp_providers' in config:
                    self.save_otp_providers_file(config)

            def load_otp_providers_file(self):
                """Load OTP providers from otp_providers.json"""
                try:
                    if os.path.exists('otp_providers.json'):
                        with open('otp_providers.json', 'r') as f:
                            return json.load(f)
                except Exception as e:
                    logger.error(f"Error loading otp_providers.json: {e}")
                return None

            def save_otp_providers_file(self, config=None):
                """Save OTP providers to otp_providers.json"""
                if config is None:
                    config = self.system_config
                try:
                    otp_data = {
                        'otp_providers': config.get('otp_providers', {}),
                        'active_otp_provider': config.get('active_otp_provider', 'seven1tel')
                    }
                    with open('otp_providers.json', 'w') as f:
                        json.dump(otp_data, f, indent=2)
                except Exception as e:
                    logger.error(f"Error saving otp_providers.json: {e}")

            def load_referral_codes(self):
                """Load or generate referral codes"""
                codes = {}
                for user_id in ADMIN_IDS:
                    codes[str(user_id)] = f"ADMIN{user_id}"
                return codes

            def handle_admin_panel(self, chat_id, message_id=None):
                """Handle Admin Panel button - only for admins"""
                # Check if user is admin
                if not self.is_admin(chat_id):
                    message = "*❌ Access Denied!*\n\nYou don't have admin permissions."
                    keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")
                    logger.warning(f"Non-admin user {chat_id} tried to access admin panel")
                    return

                # Check verification first (only for keyboard button press, not inline callback)
                if message_id is None and not self.check_channel_membership(chat_id):
                    self.send_verification_required(chat_id)
                    return

                message = "═══════════════════════\n" \
                         "*⚙️ 𝗔𝗗𝗠𝗜𝗡 𝗖𝗢𝗡𝗧𝗥𝗢𝗟 𝗣𝗔𝗡𝗘𝗟 ⚙️*\n" \
                         "═══════════════════════\n\n" \
                         "*Welcome to the admin dashboard!*\n" \
                         "Select a function below to manage your bot:\n\n" \
                         "*🌍 Manage countries and phone stock*\n" \
                         "*👥 Handle users and communications*\n" \
                         "*🔧 Configure system settings*\n" \
                         "*🔌 Manage OTP providers*"

                if message_id:
                    self.edit_message(chat_id, message_id, message, self.admin_panel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, self.admin_panel_keyboard, parse_mode="MarkdownV2")
                logger.info(f"Admin {chat_id} opened admin panel")

            def handle_admin_callback(self, callback_query_id, chat_id, callback_data, message_id):
                """Handle admin panel inline button callbacks - optimized with immediate response"""
                logger.info(f"Admin callback handler called with data: {callback_data}")

                # Check if user is admin
                if not self.is_admin(chat_id):
                    self.answer_callback_query(callback_query_id, "❌ Access Denied!", show_alert=True)
                    return

                # Handle separator lines (non-clickable)
                if callback_data == 'none':
                    self.answer_callback_query(callback_query_id)
                    return

                self.answer_callback_query_async(callback_query_id)

                if callback_data == 'admin_countries':
                    self.handle_admin_countries(chat_id, message_id)
                elif callback_data == 'add_new_country':
                    self.handle_add_new_country(chat_id, message_id)
                elif callback_data == 'update_stock_menu':
                    self.handle_update_stock_menu(chat_id, message_id)
                elif callback_data.startswith('update_stock_'):
                    country_code = callback_data.replace('update_stock_', '')
                    self.handle_update_stock(chat_id, country_code, message_id)
                elif callback_data == 'manage_groups':
                    self.handle_manage_groups(chat_id, message_id)
                elif callback_data == 'manage_channels':
                    self.handle_manage_channels(chat_id, message_id)
                elif callback_data == 'add_channel':
                    self.handle_add_channel(chat_id, message_id)
                elif callback_data.startswith('remove_channel_'):
                    channel_id = callback_data.replace('remove_channel_', '')
                    self.handle_remove_channel(chat_id, channel_id, message_id)
                elif callback_data.startswith('confirm_remove_channel_'):
                    channel_id = callback_data.replace('confirm_remove_channel_', '')
                    self.handle_confirm_remove_channel(chat_id, channel_id, message_id)
                elif callback_data == 'add_group':
                    self.handle_add_group(chat_id, message_id)
                elif callback_data.startswith('remove_group_'):
                    group_id = callback_data.replace('remove_group_', '')
                    self.handle_remove_group(chat_id, group_id, message_id)
                elif callback_data.startswith('confirm_remove_group_'):
                    group_id = callback_data.replace('confirm_remove_group_', '')
                    self.handle_confirm_remove_group(chat_id, group_id, message_id)
                elif callback_data == 'add_provider':
                    self.handle_add_otp_provider(chat_id, message_id)
                elif callback_data == 'add_otp_provider':
                    self.handle_add_otp_provider(chat_id, message_id)
                elif callback_data == 'delete_provider_menu':
                    providers = self.system_config.get('otp_providers', {})
                    message = "*🗑️ Delete Provider*\n\nSelect provider to delete:"
                    keyboard = {"inline_keyboard": []}
                    for provider_key, provider_config in providers.items():
                        if provider_key != self.active_provider:
                            keyboard["inline_keyboard"].append([{"text": f"❌ {provider_config['name']}", "callback_data": f"delete_provider_{provider_key}"}])
                    keyboard["inline_keyboard"].append([{"text": "🔙 Back to Providers", "callback_data": "otp_providers_menu"}])
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                elif callback_data.startswith('edit_columns_'):
                    provider = callback_data.replace('edit_columns_', '')
                    self.handle_edit_provider_columns(chat_id, provider, message_id)
                elif callback_data.startswith('toggle_provider_'):
                    provider = callback_data.replace('toggle_provider_', '')
                    self.handle_toggle_provider(chat_id, provider, message_id)
                elif callback_data.startswith('delete_provider_'):
                    provider = callback_data.replace('delete_provider_', '')
                    self.handle_delete_provider(chat_id, provider, message_id)
                elif callback_data.startswith('confirm_delete_provider_'):
                    provider = callback_data.replace('confirm_delete_provider_', '')
                    self.handle_confirm_delete_provider(chat_id, provider, message_id)
                elif callback_data.startswith('edit_provider_columns_'):
                    provider = callback_data.replace('edit_provider_columns_', '')
                    self.handle_edit_provider_columns(chat_id, provider, message_id)
                elif callback_data.startswith('set_column_date_'):
                    provider = callback_data.replace('set_column_date_', '')
                    self.handle_set_column_date(chat_id, provider, message_id)
                elif callback_data.startswith('set_column_number_'):
                    provider = callback_data.replace('set_column_number_', '')
                    self.handle_set_column_number(chat_id, provider, message_id)
                elif callback_data.startswith('set_column_service_'):
                    provider = callback_data.replace('set_column_service_', '')
                    self.handle_set_column_service(chat_id, provider, message_id)
                elif callback_data.startswith('set_column_message_'):
                    provider = callback_data.replace('set_column_message_', '')
                    self.handle_set_column_message(chat_id, provider, message_id)
                elif callback_data.startswith('edit_country_'):
                    country_code = callback_data.replace('edit_country_', '')
                    self.handle_edit_country(chat_id, country_code, message_id)
                elif callback_data.startswith('edit_name_'):
                    country_code = callback_data.replace('edit_name_', '')
                    self.handle_edit_country_name(chat_id, country_code, message_id)
                elif callback_data.startswith('edit_flag_'):
                    country_code = callback_data.replace('edit_flag_', '')
                    self.handle_edit_country_flag(chat_id, country_code, message_id)
                elif callback_data.startswith('edit_per_otp_'):
                    country_code = callback_data.replace('edit_per_otp_', '')
                    self.handle_edit_country_per_otp(chat_id, country_code, message_id)
                elif callback_data.startswith('toggle_status_'):
                    country_code = callback_data.replace('toggle_status_', '')
                    self.handle_toggle_country_status(chat_id, country_code, message_id)
                elif callback_data.startswith('delete_country_'):
                    country_code = callback_data.replace('delete_country_', '')
                    self.handle_delete_country(chat_id, country_code, message_id)
                elif callback_data == 'pending_withdrawals':
                    self.handle_pending_withdrawals(chat_id, message_id)
                elif callback_data == 'bot_settings':
                    self.handle_bot_settings(chat_id, message_id)
                elif callback_data == 'otp_providers_menu':
                    self.handle_otp_providers_menu(chat_id, message_id)
                elif callback_data == 'switch_provider_menu':
                    self.handle_switch_provider(chat_id, "menu", message_id)
                elif callback_data.startswith('switch_provider_'):
                    provider = callback_data.replace('switch_provider_', '')
                    self.handle_switch_provider(chat_id, provider, message_id)
                elif callback_data == 'initialize_providers':
                    self.initialize_default_providers()
                    self.handle_otp_providers_menu(chat_id, message_id)
                elif callback_data == 'check_otp_connection':
                    self.handle_check_otp_connection(chat_id, message_id)
                elif callback_data == 'view_last_sms':
                    self.handle_view_last_sms(chat_id, message_id)
                elif callback_data == 'bot_stats':
                    self.handle_bot_stats(chat_id, message_id)
                elif callback_data == 'system_edit':
                    self.handle_system_edit(chat_id, message_id)
                elif callback_data == 'broadcast_message':
                    self.handle_broadcast_message(chat_id, message_id)
                elif callback_data in ['broadcast_all', 'broadcast_verified', 'broadcast_unverified']:
                    self.handle_broadcast_target_selection(chat_id, callback_data, message_id)
                elif callback_data == 'broadcast_confirm':
                    self.handle_broadcast_confirm(chat_id, message_id)
                elif callback_data == 'broadcast_cancel':
                    self.handle_broadcast_cancel(chat_id, message_id)
                elif callback_data == 'broadcast_photo':
                    self.handle_broadcast_photo(chat_id, message_id)
                elif callback_data == 'broadcast_forward':
                    self.handle_broadcast_forward(chat_id, message_id)
                elif callback_data in ['photo_broadcast_all', 'photo_broadcast_verified', 'photo_broadcast_unverified']:
                    self.handle_photo_broadcast_target(chat_id, callback_data, message_id)
                elif callback_data in ['forward_broadcast_all', 'forward_broadcast_verified', 'forward_broadcast_unverified']:
                    self.handle_forward_broadcast_target(chat_id, callback_data, message_id)
                elif callback_data.startswith('broadcast_'):
                    self.handle_broadcast_target_selection(chat_id, callback_data, message_id)
                elif callback_data == 'back_to_admin':
                    self.handle_admin_panel(chat_id, message_id)
                elif callback_data == 'cancel_quick_add':
                    # Cancel quick add country operation
                    if chat_id in self.admin_states:
                        del self.admin_states[chat_id]
                    cancel_done_keyboard = {
                        "inline_keyboard": [
                            [{"text": "🔙 Back to Admin Panel", "callback_data": "back_to_admin"}]
                        ]
                    }
                    self.edit_message(chat_id, message_id, "*❌ Quick Add Cancelled!*", cancel_done_keyboard, parse_mode="MarkdownV2")
                elif callback_data == 'manage_admins':
                    self.handle_manage_admins(chat_id, message_id)
                elif callback_data == 'edit_min_withdraw':
                    self.handle_edit_min_withdraw(chat_id, message_id)
                elif callback_data == 'edit_per_refer':
                    self.handle_edit_per_refer(chat_id, message_id)
                elif callback_data == 'edit_cooldown':
                    self.handle_edit_cooldown(chat_id, message_id)
                elif callback_data == 'edit_otp_link':
                    self.handle_edit_otp_link(chat_id, message_id)
                elif callback_data == 'edit_numbers_per_request':
                    self.handle_edit_numbers_per_request(chat_id, message_id)
                elif callback_data == 'toggle_maintenance':
                    self.handle_toggle_maintenance(chat_id, message_id)
                elif callback_data == 'otp_settings':
                    self.handle_otp_settings(chat_id, message_id)
                elif callback_data.startswith('configure_provider_'):
                    provider = callback_data.replace('configure_provider_', '')
                    self.handle_configure_provider(chat_id, provider, message_id)
                elif callback_data.startswith('set_provider_username_'):
                    provider = callback_data.replace('set_provider_username_', '')
                    self.handle_set_provider_username(chat_id, provider, message_id)
                elif callback_data.startswith('set_provider_password_'):
                    provider = callback_data.replace('set_provider_password_', '')
                    self.handle_set_provider_password(chat_id, provider, message_id)
                elif callback_data.startswith('edit_provider_urls_'):
                    provider = callback_data.replace('edit_provider_urls_', '')
                    self.handle_edit_provider_urls(chat_id, provider, message_id)
                elif callback_data.startswith('set_provider_base_url_'):
                    provider = callback_data.replace('set_provider_base_url_', '')
                    self.handle_set_provider_base_url(chat_id, provider, message_id)
                elif callback_data.startswith('set_provider_login_page_'):
                    provider = callback_data.replace('set_provider_login_page_', '')
                    self.handle_set_provider_login_page(chat_id, provider, message_id)
                elif callback_data.startswith('set_provider_login_post_'):
                    provider = callback_data.replace('set_provider_login_post_', '')
                    self.handle_set_provider_login_post(chat_id, provider, message_id)
                elif callback_data.startswith('set_provider_data_url_'):
                    provider = callback_data.replace('set_provider_data_url_', '')
                    self.handle_set_provider_data_url(chat_id, provider, message_id)
                elif callback_data.startswith('test_provider_'):
                    provider = callback_data.replace('test_provider_', '')
                    self.handle_test_provider(chat_id, provider, message_id)
                elif callback_data == 'set_otp_username':
                    self.handle_set_otp_username(chat_id, message_id)
                elif callback_data == 'set_otp_password':
                    self.handle_set_otp_password(chat_id, message_id)
                elif callback_data == 'restart_otp_monitor':
                    self.handle_restart_otp_monitor(chat_id, message_id)
                elif callback_data == 'otp_url_config':
                    self.handle_otp_url_config(chat_id, message_id)
                elif callback_data == 'set_base_url':
                    self.handle_set_base_url(chat_id, message_id)
                elif callback_data == 'set_login_page_url':
                    self.handle_set_login_page_url(chat_id, message_id)
                elif callback_data == 'set_login_post_url':
                    self.handle_set_login_post_url(chat_id, message_id)
                elif callback_data == 'set_data_url':
                    self.handle_set_data_url(chat_id, message_id)
                elif callback_data.startswith('remove_admin_'):
                    admin_id = callback_data.replace('remove_admin_', '')
                    self.handle_remove_admin(chat_id, admin_id, message_id)
                elif callback_data == 'add_admin':
                    self.handle_add_admin(chat_id, message_id)
                elif callback_data == 'manage_bans':
                    self.handle_manage_bans(chat_id, message_id)
                elif callback_data == 'ban_user':
                    self.handle_ban_user_prompt(chat_id, message_id)
                elif callback_data == 'view_banned':
                    self.handle_view_banned(chat_id, message_id)
                elif callback_data.startswith('unban_user_'):
                    user_id = callback_data.replace('unban_user_', '')
                    self.handle_unban_user(chat_id, user_id, message_id)
                elif callback_data.startswith('confirm_unban_'):
                    user_id = callback_data.replace('confirm_unban_', '')
                    self.handle_confirm_unban(chat_id, user_id, message_id)

            def handle_manage_bans(self, chat_id, message_id=None):
                """Show ban management menu"""
                banned_count = sum(1 for u in self.users_data.values() if u.get('banned', False))

                message = f"*🚫 Ban/Unban Users*\n\n" \
                         f"*Currently Banned:* {banned_count} users\n\n" \
                         f"Select an option below:"

                keyboard = {
                    "inline_keyboard": [
                        [{"text": "🔨 Ban User", "callback_data": "ban_user"}],
                        [{"text": "📋 View Banned Users", "callback_data": "view_banned"}],
                        [{"text": "🔙 Back to Admin Panel", "callback_data": "back_to_admin"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_ban_user_prompt(self, chat_id, message_id=None):
                """Prompt admin to enter user ID to ban"""
                self.admin_states[chat_id] = {'action': 'ban_user', 'message_id': message_id}

                message = "*🔨 Ban User*\n\n" \
                         "Send the *User ID* followed by a *reason* \\(optional\\)\\.\n\n" \
                         "*Format:* `USER_ID reason`\n" \
                         "*Example:* `123456789 spamming`\n" \
                         "*Example:* `123456789`\n\n" \
                         "Type *cancel* to go back\\."

                keyboard = {
                    "inline_keyboard": [
                        [{"text": "❌ Cancel", "callback_data": "manage_bans"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_view_banned(self, chat_id, message_id=None):
                """View list of banned users with unban buttons"""
                banned_users = {uid: udata for uid, udata in self.users_data.items() if udata.get('banned', False)}

                if not banned_users:
                    message = "*📋 Banned Users*\n\n" \
                             "*No users are currently banned\\.*"
                    keyboard = {
                        "inline_keyboard": [
                            [{"text": "🔙 Back to Ban Menu", "callback_data": "manage_bans"}]
                        ]
                    }
                else:
                    message = f"*📋 Banned Users ({len(banned_users)})*\n\n"
                    keyboard_buttons = []

                    for uid, udata in banned_users.items():
                        name = udata.get('name', 'Unknown')
                        username = udata.get('username', '')
                        banned_at = udata.get('banned_at', 'Unknown')
                        banned_by = udata.get('banned_by', 'Unknown')
                        reason = udata.get('ban_reason', 'No reason')

                        username_display = f" (@{username})" if username else ""
                        message += f"*•* `{uid}` \\- {self.escape_mdv2(name)}{self.escape_mdv2(username_display)}\n"
                        message += f"  📝 {self.escape_mdv2(reason)}\n"
                        message += f"  🕐 {self.escape_mdv2(banned_at[:10] if len(banned_at) > 10 else banned_at)}\n\n"

                        keyboard_buttons.append([{"text": f"✅ Unban {name} ({uid})", "callback_data": f"unban_user_{uid}"}])

                    keyboard_buttons.append([{"text": "🔙 Back to Ban Menu", "callback_data": "manage_bans"}])
                    keyboard = {"inline_keyboard": keyboard_buttons}

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_unban_user(self, chat_id, user_id, message_id=None):
                """Show confirmation before unbanning"""
                user_data = self.users_data.get(user_id, {})
                name = user_data.get('name', 'Unknown')
                reason = user_data.get('ban_reason', 'No reason')

                message = f"*✅ Confirm Unban*\n\n" \
                         f"*User ID:* `{user_id}`\n" \
                         f"*Name:* {self.escape_mdv2(name)}\n" \
                         f"*Ban Reason:* {self.escape_mdv2(reason)}\n\n" \
                         f"Are you sure you want to unban this user?"

                keyboard = {
                    "inline_keyboard": [
                        [{"text": "✅ Yes, Unban", "callback_data": f"confirm_unban_{user_id}"}],
                        [{"text": "❌ Cancel", "callback_data": "view_banned"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_confirm_unban(self, chat_id, user_id, message_id=None):
                """Unban a user"""
                if user_id in self.users_data:
                    self.users_data[user_id]['banned'] = False
                    self.users_data[user_id].pop('banned_at', None)
                    self.users_data[user_id].pop('banned_by', None)
                    self.users_data[user_id].pop('ban_reason', None)
                    self.save_users()

                    name = self.users_data[user_id].get('name', 'Unknown')
                    message = f"*✅ User Unbanned!*\n\n" \
                             f"*User ID:* `{user_id}`\n" \
                             f"*Name:* {self.escape_mdv2(name)}\n\n" \
                             f"This user can now use the bot again\\."

                    try:
                        self.send_message(int(user_id), "✅ *You have been unbanned!*\n\nYou can now use the bot again\\. Send /start to begin\\.", parse_mode="MarkdownV2")
                    except Exception:
                        pass
                else:
                    message = f"*❌ User `{user_id}` not found in database\\.*"

                keyboard = {
                    "inline_keyboard": [
                        [{"text": "📋 View Banned Users", "callback_data": "view_banned"}],
                        [{"text": "🔙 Back to Ban Menu", "callback_data": "manage_bans"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_bot_settings(self, chat_id, message_id=None):
                """Handle bot settings menu"""
                # Create bot settings keyboard
                settings_keyboard = {
                    "inline_keyboard": [
                        [{"text": "📊 Bot Statistics", "callback_data": "bot_stats"}],
                        [{"text": "⚙️ System Edit", "callback_data": "system_edit"}],
                        [{"text": "📢 Broadcast Message", "callback_data": "broadcast_message"}],
                        [{"text": "🔙 Back to Admin Panel", "callback_data": "back_to_admin"}]
                    ]
                }

                message = "*⚙️ Bot Settings*\n\n" \
                         "Select an option to configure bot settings:"

                if message_id:
                    self.edit_message(chat_id, message_id, message, settings_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, settings_keyboard, parse_mode="MarkdownV2")

            def handle_bot_stats(self, chat_id, message_id=None):
                """Handle bot statistics display"""
                total_users = len(self.users_data)
                verified_users = sum(1 for user in self.users_data.values() if user.get('verified', False))
                banned_users = sum(1 for user in self.users_data.values() if user.get('banned', False))
                total_balance = sum(user.get('balance_usd', 0.0) for user in self.users_data.values())
                total_referrals = sum(user.get('referrals_count', 0) for user in self.users_data.values())

                # Calculate withdrawal statistics
                total_withdrawals = 0.0
                pending_withdrawals = 0.0
                approved_withdrawals = 0.0
                pending_count = 0
                approved_count = 0

                # Load withdrawal data from pending_withdrawals
                if hasattr(self, 'pending_withdrawals'):
                    for withdrawal in self.pending_withdrawals.values():
                        amount = withdrawal.get('amount_usd', 0.0)
                        status = withdrawal.get('status', 'pending')

                        total_withdrawals += amount

                        if status == 'pending':
                            pending_withdrawals += amount
                            pending_count += 1
                        elif status == 'approved':
                            approved_withdrawals += amount
                            approved_count += 1

                # Calculate SMS statistics
                today_sms = 0
                month_sms = 0

                try:
                    today = datetime.now().strftime('%Y-%m-%d')
                    current_month = datetime.now().strftime('%Y-%m')

                    for user_data in self.users_data.values():
                        otp_history = user_data.get('otp_history', [])
                        for otp_entry in otp_history:
                            otp_date = otp_entry.get('timestamp', '')
                            if otp_date.startswith(today):
                                today_sms += 1
                            if otp_date.startswith(current_month):
                                month_sms += 1
                except:
                    pass

                # Calculate total numbers assigned
                total_numbers_assigned = sum(user.get('numbers_assigned', 0) for user in self.users_data.values())

                message = f"*📊 Bot Statistics*\n\n" \
                         f"*👥 Total Users:* {total_users}\n" \
                         f"*✅ Verified Users:* {verified_users}\n" \
                         f"*🚫 Banned Users:* {banned_users}\n" \
                         f"*💰 Total Balance:* ${total_balance:.4f}\n" \
                         f"*🔗 Total Referrals:* {total_referrals}\n" \
                         f"*📱 Numbers Assigned:* {total_numbers_assigned}\n\n" \
                         f"*💸 Withdrawal Stats:*\n" \
                         f"├ *Total Withdraw:* ${total_withdrawals:.2f}\n" \
                         f"├ *Pending Withdraw:* ${pending_withdrawals:.2f} ({pending_count})\n" \
                         f"└ *Approved Withdraw:* ${approved_withdrawals:.2f} ({approved_count})\n\n" \
                         f"*📨 SMS Stats:*\n" \
                         f"├ *Today SMS:* {today_sms}\n" \
                         f"└ *This Month SMS:* {month_sms}\n\n" \
                         f"*Updated:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"

                back_keyboard = {
                    "inline_keyboard": [[{"text": "🔙 Back to Settings", "callback_data": "bot_settings"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, back_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, back_keyboard, parse_mode="MarkdownV2")

            def handle_pending_withdrawals(self, chat_id, message_id=None):
                """Handle pending withdrawals display for admins"""
                # Filter only truly pending withdrawals (not approved or cancelled)
                truly_pending = {}
                if hasattr(self, 'pending_withdrawals') and self.pending_withdrawals:
                    for transaction_id, withdrawal in self.pending_withdrawals.items():
                        if withdrawal.get('status', 'pending') == 'pending':
                            truly_pending[transaction_id] = withdrawal

                if not truly_pending:
                    message = "*💸 Pending Withdrawals*\n\n" \
                             "*❌ No pending withdrawal requests found.*\n\n" \
                             "All withdrawal requests have been processed or no requests have been made yet."

                    back_keyboard = {
                        "inline_keyboard": [[{"text": "🔙 Back to Admin Panel", "callback_data": "back_to_admin"}]]
                    }

                    if message_id:
                        self.edit_message(chat_id, message_id, message, back_keyboard, parse_mode="MarkdownV2")
                    else:
                        self.send_message(chat_id, message, back_keyboard, parse_mode="MarkdownV2")
                    return

                # Build list of truly pending withdrawals
                pending_count = len(truly_pending)
                message = f"*💸 Pending Withdrawals ({pending_count})*\n\n"

                withdrawal_buttons = []

                for transaction_id, withdrawal in list(truly_pending.items())[:10]:  # Show max 10
                    user_id = withdrawal['user_id']
                    user_name = withdrawal['user_name']
                    method = withdrawal['method']
                    amount_bdt = withdrawal['amount_bdt']
                    amount_usd = withdrawal['amount_usd']
                    timestamp = withdrawal['timestamp']
                    payment_info = withdrawal.get('payment_info', 'N/A')

                    # Format time
                    try:
                        from datetime import datetime
                        time_obj = datetime.fromisoformat(timestamp.replace('Z', '+00:00') if timestamp.endswith('Z') else timestamp)
                        time_str = time_obj.strftime('%m/%d %H:%M')
                    except:
                        time_str = timestamp[:16]

                    # Create withdrawal entry
                    message += f"*🆔* {transaction_id[:15]}...\n" \
                              f"*👤* {user_name} (ID: {user_id})\n" \
                              f"*🏦* {method.title()}: {payment_info[:15]}...\n" \
                              f"*💸 Amount:* {amount_bdt} BDT (${amount_usd:.4f})\n" \
                              f"*⏰* {time_str}\n\n"

                    # Add approve/cancel buttons for this withdrawal
                    withdrawal_buttons.append([
                        {"text": f"✅ Approve {transaction_id[:8]}", "callback_data": f"approve_withdrawal_{transaction_id}"},
                        {"text": f"❌ Cancel {transaction_id[:8]}", "callback_data": f"cancel_withdrawal_{transaction_id}"}
                    ])

                if pending_count > 10:
                    message += f"... and {pending_count - 10} more pending withdrawals"

                # Add navigation buttons
                withdrawal_buttons.append([{"text": "🔄 Refresh", "callback_data": "pending_withdrawals"}])
                withdrawal_buttons.append([{"text": "🔙 Back to Admin Panel", "callback_data": "back_to_admin"}])

                withdrawal_keyboard = {"inline_keyboard": withdrawal_buttons}

                if message_id:
                    self.edit_message(chat_id, message_id, message, withdrawal_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, withdrawal_keyboard, parse_mode="MarkdownV2")

            def handle_system_edit(self, chat_id, message_id=None):
                """Handle system edit menu"""
                import platform
                import sys

                # Create system edit keyboard with editable options
                maintenance_status = self.system_config.get('maintenance_mode', False)
                maintenance_text = "🟥 Turn OFF" if maintenance_status else "🟢 Turn ON"

                current_otp_link = self.system_config.get('otp_group_link', otp_group_link)

                system_keyboard = {
                    "inline_keyboard": [
                        [{"text": f"🔧 Maintenance {maintenance_text}", "callback_data": "toggle_maintenance"}],
                        [{"text": "👨‍💼 Manage Admins", "callback_data": "manage_admins"}],
                        [{"text": "💰 Edit Min Withdraw", "callback_data": "edit_min_withdraw"}],
                        [{"text": "🎁 Per Refer Settings", "callback_data": "edit_per_refer"}],
                        [{"text": "⏱️ Cooldown Timer", "callback_data": "edit_cooldown"}],
                        [{"text": "🔗 Edit OTP View Link", "callback_data": "edit_otp_link"}],
                        [{"text": "🔢 Numbers Per Request", "callback_data": "edit_numbers_per_request"}],
                        [{"text": "🔙 Back to Settings", "callback_data": "bot_settings"}]
                    ]
                }

                maintenance_status = self.system_config.get('maintenance_mode', False)
                bot_status = "🔴 Maintenance" if maintenance_status else "🟢 Running"
                cooldown_seconds = self.system_config.get('cooldown_seconds', 6)

                message = f"*⚙️ System Edit*\n\n" \
                         f"*🤖 Bot Status:* {bot_status}\n" \
                         f"*📢 Main Channel:* {CHANNEL_INVITE_LINK1}\n" \
                         f"*💰 Min Withdraw:* ${self.system_config.get('min_withdraw', 0.0001):.4f}\n" \
                         f"*🎁 Per Refer:* ${self.system_config.get('per_refer', 0.0000):.4f}\n" \
                         f"*⏱️ Cooldown:* {cooldown_seconds} seconds\n" \
                         f"*🔗 OTP View Link:* {current_otp_link}\n" \
                         f"*🔢 Numbers Per Request:* {self.system_config.get('numbers_per_request', 1)}\n\n" \
                         f"*Select system setting to edit:*"

                if message_id:
                    self.edit_message(chat_id, message_id, message, system_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, system_keyboard, parse_mode="MarkdownV2")

            def handle_toggle_maintenance(self, chat_id, message_id=None):
                """Handle maintenance mode toggle"""
                current_maintenance = self.system_config.get('maintenance_mode', False)
                new_maintenance = not current_maintenance

                # Update system config
                self.system_config['maintenance_mode'] = new_maintenance
                self.save_system_config()

                status_text = "🔴 MAINTENANCE" if new_maintenance else "🟢 RUNNING"
                message = f"*✅ Maintenance Mode Updated!*\n\n" \
                         f"*Bot Status:* {status_text}\n\n" \
                         f"Returning to System Edit..."

                self.send_message(chat_id, message, parse_mode="MarkdownV2")
                time.sleep(2)
                self.handle_system_edit(chat_id)

            def is_maintenance_mode(self):
                """Check if bot is in maintenance mode"""
                return self.system_config.get('maintenance_mode', False)

            def send_maintenance_message(self, chat_id):
                """Send maintenance message to users"""
                message = "*🔧 Under Maintenance*\n\n" \
                         "The bot is currently undergoing maintenance.\n" \
                         "Please try again later."

                self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def handle_edit_numbers_per_request(self, chat_id, message_id=None):
                """Handle numbers per request editing"""
                current_count = self.system_config.get('numbers_per_request', 1)

                self.admin_states[chat_id] = "waiting_numbers_per_request"

                message = f"*🔢 Edit Numbers Per Request*\n\n" \
                         f"*Current:* {current_count} number(s) per request\n\n" \
                         f"This controls how many numbers a user gets each time they press Get Number or Change Number.\n\n" \
                         f"*Send a number between 1 and 10:*\n\n" \
                         f"Type 'cancel' to cancel."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "system_edit"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_edit_otp_link(self, chat_id, message_id=None):
                """Handle OTP View link editing"""
                current_link = self.system_config.get('otp_group_link', otp_group_link)

                self.admin_states[chat_id] = {
                    'action': 'editing_otp_link',
                    'message_id': message_id
                }

                message = f"*🔗 Edit OTP View Link*\n\n" \
                         f"*Current Link:* {current_link}\n\n" \
                         f"*Send the new OTP group/channel link:*\n\n" \
                         f"*Example:*\n" \
                         f"• https://t.me/+WfxLWQL0cFE3Yjg1\n" \
                         f"• https://t.me/+WfxLWQL0cFE3Yjg1\n\n" \
                         f"Type 'cancel' to cancel."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "system_edit"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_edit_min_withdraw(self, chat_id, message_id=None):
                """Handle minimum withdrawal amount editing"""
                current_min = self.system_config.get('min_withdraw', 0.0001)
                message = f"*💰 Edit Minimum Withdrawal*\n\n" \
                         f"*Current minimum:* ${current_min:.2f}\n\n" \
                         f"*📝 Send the new minimum amount* (e.g., 0.50)\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "system_edit"}]]
                }

                # Set admin state to expect min withdraw input
                self.admin_states[chat_id] = "waiting_min_withdraw_input"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_edit_per_refer(self, chat_id, message_id=None):
                """Handle per referral amount editing"""
                current_refer = self.system_config.get('per_refer', 0.0000)
                message = f"*🎁 Edit Per Refer Settings*\n\n" \
                         f"*Current per refer amount:* ${current_refer:.2f}\n\n" \
                         f"*📝 Send the new per refer amount* (e.g., 0.10)\n" \
                         f"Higher amounts encourage more referrals.\n\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "system_edit"}]]
                }

                # Set admin state to expect per refer input
                self.admin_states[chat_id] = "waiting_per_refer_input"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_edit_cooldown(self, chat_id, message_id=None):
                """Handle cooldown timer editing"""
                current_cooldown = self.system_config.get('cooldown_seconds', 6)
                message = f"*⏱️ Edit Cooldown Timer*\n\n" \
                         f"*Current cooldown:* {current_cooldown} seconds\n\n" \
                         f"*📝 Send new cooldown in seconds* (e.g., 10, 30, 60)\n" \
                         f"This sets how long users must wait before changing their number.\n\n" \
                         f"Press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "system_edit"}]]
                }

                # Set admin state to expect cooldown input
                self.admin_states[chat_id] = "waiting_cooldown_input"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_broadcast_message(self, chat_id, message_id=None):
                """Handle broadcast message setup"""
                total_users = len(self.users_data)
                verified_users = sum(1 for user in self.users_data.values() if user.get('verified', False))
                unverified_users = total_users - verified_users

                message = f"*📢 Broadcast Message*\n\n" \
                         f"*👥 Total Users:* {total_users}\n" \
                         f"*✅ Verified Users:* {verified_users}\n" \
                         f"*❌ Unverified Users:* {unverified_users}\n\n" \
                         f"*Select target audience for your broadcast:*"

                broadcast_keyboard = {
                    "inline_keyboard": [
                        [{"text": f"👥 All Users ({total_users})", "callback_data": "broadcast_all"}],
                        [{"text": f"✅ Verified Only ({verified_users})", "callback_data": "broadcast_verified"}],
                        [{"text": f"❌ Unverified Only ({unverified_users})", "callback_data": "broadcast_unverified"}],
                        [{"text": "📸 Broadcast Photo", "callback_data": "broadcast_photo"}],
                        [{"text": "🔄 Forward Post Broadcast", "callback_data": "broadcast_forward"}],
                        [{"text": "🔙 Back to Settings", "callback_data": "bot_settings"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, broadcast_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, broadcast_keyboard, parse_mode="MarkdownV2")

            def handle_broadcast_target_selection(self, chat_id, callback_data, message_id=None):
                """Handle broadcast target selection"""
                logger.info(f"Broadcast target selection called with callback_data: {callback_data}")
                target_type = callback_data.replace('broadcast_', '')

                # Set admin state for broadcast input
                self.admin_states[chat_id] = {
                    'action': 'waiting_broadcast_message',
                    'target': target_type,
                    'message_id': message_id
                }

                target_names = {
                    'all': 'All Users',
                    'verified': 'Verified Users Only',
                    'unverified': 'Unverified Users Only'
                }

                target_name = target_names.get(target_type, 'Unknown')

                message = f"*📝 Compose Broadcast Message*\n\n" \
                         f"*🎯 Target:* {target_name}\n\n" \
                         f"*Please type your broadcast message:*\n\n" \
                         f"*💡 Tips:*\n" \
                         f"• Keep it clear and concise\n" \
                         f"• Use emojis to make it engaging\n" \
                         f"• Test with shorter messages first\n\n" \
                         f"Type 'cancel' to cancel this broadcast."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "broadcast_message"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_broadcast_confirm(self, chat_id, message_id=None):
                """Handle broadcast confirmation"""
                admin_state = self.admin_states.get(chat_id)

                if not admin_state or admin_state.get('action') != 'waiting_broadcast_confirmation':
                    self.send_message(chat_id, "*❌ No broadcast pending confirmation.*", parse_mode="MarkdownV2")
                    return

                target_type = admin_state.get('target')
                broadcast_text = admin_state.get('message')

                # Clear admin state
                del self.admin_states[chat_id]

                # Send broadcast
                self.send_broadcast_message(chat_id, broadcast_text, target_type)

            def handle_broadcast_cancel(self, chat_id, message_id=None):
                """Handle broadcast cancellation"""
                admin_state = self.admin_states.get(chat_id)

                if admin_state and admin_state.get('action') == 'waiting_broadcast_confirmation':
                    del self.admin_states[chat_id]

                message = "*❌ Broadcast cancelled.*\n\nReturning to broadcast menu..."

                if message_id:
                    cancel_keyboard = {
                        "inline_keyboard": [[{"text": "🔙 Back to Broadcast", "callback_data": "broadcast_message"}]]
                    }
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")

                try:
                    self.thread_pool.submit(lambda: (time.sleep(2.0), self.handle_broadcast_message(chat_id)))
                except Exception:
                    pass

            def handle_broadcast_photo(self, chat_id, message_id=None):
                """Handle broadcast photo setup - ask admin to select target"""
                total_users = len(self.users_data)
                verified_users = sum(1 for user in self.users_data.values() if user.get('verified', False))
                unverified_users = total_users - verified_users

                message = f"*📸 Photo Broadcast*\n\n" \
                         f"*👥 Total Users:* {total_users}\n" \
                         f"*✅ Verified Users:* {verified_users}\n" \
                         f"*❌ Unverified Users:* {unverified_users}\n\n" \
                         f"*Select target audience:*"

                photo_target_keyboard = {
                    "inline_keyboard": [
                        [{"text": f"👥 All Users ({total_users})", "callback_data": "photo_broadcast_all"}],
                        [{"text": f"✅ Verified Only ({verified_users})", "callback_data": "photo_broadcast_verified"}],
                        [{"text": f"❌ Unverified Only ({unverified_users})", "callback_data": "photo_broadcast_unverified"}],
                        [{"text": "🔙 Back to Broadcast", "callback_data": "broadcast_message"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, photo_target_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, photo_target_keyboard, parse_mode="MarkdownV2")

            def handle_photo_broadcast_target(self, chat_id, callback_data, message_id=None):
                """Handle photo broadcast target selection"""
                target_type = callback_data.replace('photo_broadcast_', '')

                self.admin_states[chat_id] = {
                    'action': 'waiting_broadcast_photo',
                    'target': target_type,
                    'message_id': message_id
                }

                target_names = {
                    'all': 'All Users',
                    'verified': 'Verified Users Only',
                    'unverified': 'Unverified Users Only'
                }
                target_name = target_names.get(target_type, 'Unknown')

                message = f"*📸 Photo Broadcast*\n\n" \
                         f"*🎯 Target:* {target_name}\n\n" \
                         f"*Send me a photo/screenshot now.*\n" \
                         f"You can add a caption with the photo.\n\n" \
                         f"*💡 Tips:*\n" \
                         f"• Send as photo (not as file)\n" \
                         f"• Add caption text with the photo\n" \
                         f"• Photo will be sent to all {target_name.lower()}\n\n" \
                         f"Type 'cancel' to cancel."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "broadcast_message"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_broadcast_forward(self, chat_id, message_id=None):
                """Handle forward/premium post broadcast setup"""
                total_users = len(self.users_data)
                verified_users = sum(1 for user in self.users_data.values() if user.get('verified', False))
                unverified_users = total_users - verified_users

                message = f"*🔄 Forward Post Broadcast*\n\n" \
                         f"*👥 Total Users:* {total_users}\n" \
                         f"*✅ Verified Users:* {verified_users}\n" \
                         f"*❌ Unverified Users:* {unverified_users}\n\n" \
                         f"*Select target audience:*"

                forward_target_keyboard = {
                    "inline_keyboard": [
                        [{"text": f"👥 All Users ({total_users})", "callback_data": "forward_broadcast_all"}],
                        [{"text": f"✅ Verified Only ({verified_users})", "callback_data": "forward_broadcast_verified"}],
                        [{"text": f"❌ Unverified Only ({unverified_users})", "callback_data": "forward_broadcast_unverified"}],
                        [{"text": "🔙 Back to Broadcast", "callback_data": "broadcast_message"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, forward_target_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, forward_target_keyboard, parse_mode="MarkdownV2")

            def handle_forward_broadcast_target(self, chat_id, callback_data, message_id=None):
                """Handle forward broadcast target selection"""
                target_type = callback_data.replace('forward_broadcast_', '')

                self.admin_states[chat_id] = {
                    'action': 'waiting_broadcast_forward',
                    'target': target_type,
                    'message_id': message_id
                }

                target_names = {
                    'all': 'All Users',
                    'verified': 'Verified Users Only',
                    'unverified': 'Unverified Users Only'
                }
                target_name = target_names.get(target_type, 'Unknown')

                message = f"*🔄 Forward Post Broadcast*\n\n" \
                         f"*🎯 Target:* {target_name}\n\n" \
                         f"*Forward any message/post to me now.*\n\n" \
                         f"*Supported content:*\n" \
                         f"• Text messages\n" \
                         f"• Photos with captions\n" \
                         f"• Videos, documents, stickers\n" \
                         f"• Premium/restricted channel posts\n" \
                         f"• Any forwarded content\n\n" \
                         f"*💡 Just forward the post here and it will be*\n" \
                         f"*copied to all {target_name.lower()}!*\n\n" \
                         f"Type 'cancel' to cancel."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "broadcast_message"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def send_broadcast_message(self, admin_chat_id, broadcast_text, target_type):
                """Send broadcast message to selected users - runs in thread pool"""
                try:
                    self.thread_pool.submit(self._broadcast_worker, admin_chat_id, broadcast_text, target_type)
                except Exception:
                    Thread(target=self._broadcast_worker, args=(admin_chat_id, broadcast_text, target_type), daemon=True).start()
                logger.info(f"Broadcast started in background for admin {admin_chat_id}")

            def _broadcast_worker(self, admin_chat_id, broadcast_text, target_type):
                """Worker function that sends broadcasts in background"""
                target_users = []

                # Filter users based on target type
                for user_id, user_data in self.users_data.items():
                    try:
                        user_id_int = int(user_id)
                        if target_type == 'all':
                            target_users.append(user_id_int)
                        elif target_type == 'verified' and user_data.get('verified', False):
                            target_users.append(user_id_int)
                        elif target_type == 'unverified' and not user_data.get('verified', False):
                            target_users.append(user_id_int)
                    except ValueError:
                        continue

                if not target_users:
                    self.send_message(admin_chat_id, "*❌ No users found for the selected target!*", parse_mode="MarkdownV2")
                    return

                # Send broadcast confirmation
                target_names = {
                    'all': 'All Users',
                    'verified': 'Verified Users',
                    'unverified': 'Unverified Users'
                }

                start_message = f"*📢 Broadcast Started!*\n\n" \
                               f"*🎯 Target:* {target_names.get(target_type, 'Unknown')}\n" \
                               f"*👥 Users to message:* {len(target_users)}\n\n" \
                               f"*✅ Bot will continue working normally*\n" \
                               f"*📊 You'll receive a report when done...*"

                self.send_message(admin_chat_id, start_message, parse_mode="MarkdownV2")

                # Send broadcast to users with progress updates
                success_count = 0
                failed_count = 0
                total = len(target_users)
                last_update = 0

                for idx, user_id in enumerate(target_users, 1):
                    try:
                        result = self.send_message(user_id, f"*📢 Admin Broadcast*\n\n{broadcast_text}", parse_mode="MarkdownV2")
                        if result and result.get('ok'):
                            success_count += 1
                        else:
                            failed_count += 1
                            logger.warning(f"Failed to send broadcast to user {user_id}")

                        # Send progress update every 25% or every 100 messages
                        progress_pct = (idx / total) * 100
                        if progress_pct - last_update >= 25 or (idx % 100 == 0):
                            update_msg = f"*📊 Broadcast Progress:* {idx}/{total} ({progress_pct:.0f}%)\n" \
                                        f"*✅ Sent:* {success_count} | *❌ Failed:* {failed_count}"
                            self.send_message(admin_chat_id, update_msg, parse_mode="MarkdownV2")
                            last_update = progress_pct

                        # Small delay to avoid rate limiting (reduced for speed)
                        time.sleep(0.05)

                    except Exception as e:
                        failed_count += 1
                        logger.error(f"Error sending broadcast to user {user_id}: {e}")

                # Send completion report
                report_message = f"*✅ Broadcast Completed!*\n\n" \
                                f"*📊 Final Results:*\n" \
                                f"*✅ Successfully sent:* {success_count}\n" \
                                f"*❌ Failed to send:* {failed_count}\n" \
                                f"*👥 Total attempted:* {total}\n" \
                                f"*📈 Success Rate:* {(success_count/total*100):.1f}%\n\n" \
                                f"*📝 Message:* {broadcast_text[:50]}{'...' if len(broadcast_text) > 50 else ''}"

                back_keyboard = {
                    "inline_keyboard": [[{"text": "🔙 Back to Settings", "callback_data": "bot_settings"}]]
                }

                self.send_message(admin_chat_id, report_message, back_keyboard, parse_mode="MarkdownV2")
                logger.info(f"Broadcast completed: {success_count} success, {failed_count} failed")

            def send_photo_broadcast(self, admin_chat_id, photo_file_id, caption, target_type):
                """Send photo broadcast to users in thread pool"""
                try:
                    self.thread_pool.submit(self._photo_broadcast_worker, admin_chat_id, photo_file_id, caption, target_type)
                except Exception:
                    Thread(target=self._photo_broadcast_worker, args=(admin_chat_id, photo_file_id, caption, target_type), daemon=True).start()
                logger.info(f"Photo broadcast started for admin {admin_chat_id}")

            def _photo_broadcast_worker(self, admin_chat_id, photo_file_id, caption, target_type):
                """Worker for photo broadcast"""
                target_users = self._get_target_users(target_type)

                if not target_users:
                    self.send_message(admin_chat_id, "*❌ No users found for the selected target!*", parse_mode="MarkdownV2")
                    return

                target_names = {'all': 'All Users', 'verified': 'Verified Users', 'unverified': 'Unverified Users'}

                start_message = f"*📸 Photo Broadcast Started!*\n\n" \
                               f"*🎯 Target:* {target_names.get(target_type, 'Unknown')}\n" \
                               f"*👥 Users to message:* {len(target_users)}\n\n" \
                               f"*📊 You'll receive a report when done...*"
                self.send_message(admin_chat_id, start_message, parse_mode="MarkdownV2")

                success_count = 0
                failed_count = 0
                total = len(target_users)
                last_update = 0

                for idx, user_id in enumerate(target_users, 1):
                    try:
                        broadcast_caption = f"*📢 Admin Broadcast*\n\n{caption}" if caption else "*📢 Admin Broadcast*"
                        result = self.send_photo(user_id, photo_file_id, caption=broadcast_caption, parse_mode="MarkdownV2")
                        if result and result.get('ok'):
                            success_count += 1
                        else:
                            failed_count += 1
                        progress_pct = (idx / total) * 100
                        if progress_pct - last_update >= 25 or (idx % 100 == 0):
                            update_msg = f"*📊 Photo Broadcast Progress:* {idx}/{total} ({progress_pct:.0f}%)\n" \
                                        f"*✅ Sent:* {success_count} | *❌ Failed:* {failed_count}"
                            self.send_message(admin_chat_id, update_msg, parse_mode="MarkdownV2")
                            last_update = progress_pct
                        time.sleep(0.05)
                    except Exception as e:
                        failed_count += 1
                        logger.error(f"Error sending photo broadcast to user {user_id}: {e}")

                report_message = f"*✅ Photo Broadcast Completed!*\n\n" \
                                f"*📊 Final Results:*\n" \
                                f"*✅ Successfully sent:* {success_count}\n" \
                                f"*❌ Failed to send:* {failed_count}\n" \
                                f"*👥 Total attempted:* {total}\n" \
                                f"*📈 Success Rate:* {(success_count/total*100):.1f}%"
                back_keyboard = {"inline_keyboard": [[{"text": "🔙 Back to Settings", "callback_data": "bot_settings"}]]}
                self.send_message(admin_chat_id, report_message, back_keyboard, parse_mode="MarkdownV2")
                logger.info(f"Photo broadcast completed: {success_count} success, {failed_count} failed")

            def send_forward_broadcast(self, admin_chat_id, from_chat_id, message_id, target_type):
                """Send forward/copy broadcast to users in thread pool"""
                try:
                    self.thread_pool.submit(self._forward_broadcast_worker, admin_chat_id, from_chat_id, message_id, target_type)
                except Exception:
                    Thread(target=self._forward_broadcast_worker, args=(admin_chat_id, from_chat_id, message_id, target_type), daemon=True).start()
                logger.info(f"Forward broadcast started for admin {admin_chat_id}")

            def _forward_broadcast_worker(self, admin_chat_id, from_chat_id, source_message_id, target_type):
                """Worker for forward/copy broadcast"""
                target_users = self._get_target_users(target_type)

                if not target_users:
                    self.send_message(admin_chat_id, "*❌ No users found for the selected target!*", parse_mode="MarkdownV2")
                    return

                target_names = {'all': 'All Users', 'verified': 'Verified Users', 'unverified': 'Unverified Users'}

                start_message = f"*🔄 Forward Broadcast Started!*\n\n" \
                               f"*🎯 Target:* {target_names.get(target_type, 'Unknown')}\n" \
                               f"*👥 Users to message:* {len(target_users)}\n\n" \
                               f"*📊 You'll receive a report when done...*"
                self.send_message(admin_chat_id, start_message, parse_mode="MarkdownV2")

                success_count = 0
                failed_count = 0
                total = len(target_users)
                last_update = 0

                for idx, user_id in enumerate(target_users, 1):
                    try:
                        result = self.copy_message(user_id, from_chat_id, source_message_id)
                        if result and result.get('ok'):
                            success_count += 1
                        else:
                            failed_count += 1
                        progress_pct = (idx / total) * 100
                        if progress_pct - last_update >= 25 or (idx % 100 == 0):
                            update_msg = f"*📊 Forward Broadcast Progress:* {idx}/{total} ({progress_pct:.0f}%)\n" \
                                        f"*✅ Sent:* {success_count} | *❌ Failed:* {failed_count}"
                            self.send_message(admin_chat_id, update_msg, parse_mode="MarkdownV2")
                            last_update = progress_pct
                        time.sleep(0.05)
                    except Exception as e:
                        failed_count += 1
                        logger.error(f"Error sending forward broadcast to user {user_id}: {e}")

                report_message = f"*✅ Forward Broadcast Completed!*\n\n" \
                                f"*📊 Final Results:*\n" \
                                f"*✅ Successfully sent:* {success_count}\n" \
                                f"*❌ Failed to send:* {failed_count}\n" \
                                f"*👥 Total attempted:* {total}\n" \
                                f"*📈 Success Rate:* {(success_count/total*100):.1f}%"
                back_keyboard = {"inline_keyboard": [[{"text": "🔙 Back to Settings", "callback_data": "bot_settings"}]]}
                self.send_message(admin_chat_id, report_message, back_keyboard, parse_mode="MarkdownV2")
                logger.info(f"Forward broadcast completed: {success_count} success, {failed_count} failed")

            def _get_target_users(self, target_type):
                """Get filtered list of target user IDs"""
                target_users = []
                for user_id, user_data in self.users_data.items():
                    try:
                        user_id_int = int(user_id)
                        if target_type == 'all':
                            target_users.append(user_id_int)
                        elif target_type == 'verified' and user_data.get('verified', False):
                            target_users.append(user_id_int)
                        elif target_type == 'unverified' and not user_data.get('verified', False):
                            target_users.append(user_id_int)
                    except ValueError:
                        continue
                return target_users

            def handle_manage_admins(self, chat_id, message_id=None):
                """Handle admin management"""
                admin_list = "\n".join([f"👨‍💼 {admin_id}" for admin_id in ADMIN_IDS])

                message = f"*👨‍💼 Admin Management*\n\n" \
                         f"*📊 Total Admins:* {len(ADMIN_IDS)}\n\n" \
                         f"*Current Admins:*\n{admin_list}\n\n" \
                         f"*Select an action:*"

                # Create admin management keyboard
                admin_buttons = []

                # Add remove buttons for each admin (except the current one)
                for admin_id in ADMIN_IDS:
                    if admin_id != chat_id:  # Don't allow removing themselves
                        admin_buttons.append([{"text": f"❌ Remove {admin_id}", "callback_data": f"remove_admin_{admin_id}"}])

                admin_buttons.extend([
                    [{"text": "➕ Add New Admin", "callback_data": "add_admin"}],
                    [{"text": "🔙 Back to System Edit", "callback_data": "system_edit"}]
                ])

                admin_keyboard = {"inline_keyboard": admin_buttons}

                if message_id:
                    self.edit_message(chat_id, message_id, message, admin_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, admin_keyboard, parse_mode="MarkdownV2")

            def handle_add_admin(self, chat_id, message_id=None):
                """Handle add new admin"""
                self.admin_states[chat_id] = "waiting_admin_id"

                message = f"*➕ Add New Admin*\n\n" \
                         f"*Please send the Telegram User ID of the new admin.*\n\n" \
                         f"*💡 How to get User ID:*\n" \
                         f"• Ask the user to send /start to @userinfobot\n" \
                         f"• The bot will reply with their User ID\n\n" \
                         f"*Example:* 1234567890\n\n" \
                         f"Type 'cancel' to cancel this operation."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "manage_admins"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_remove_admin(self, chat_id, admin_id_str, message_id=None):
                """Handle remove admin"""
                global ADMIN_IDS
                try:
                    admin_id = int(admin_id_str)

                    if admin_id == chat_id:
                        message = "*❌ You cannot remove yourself as admin!*"
                        self.send_message(chat_id, message, parse_mode="MarkdownV2")
                        return

                    if admin_id in ADMIN_IDS:
                        ADMIN_IDS.remove(admin_id)

                        message = f"*✅ Admin Removed Successfully!*\n\n" \
                                 f"*Removed:* {admin_id}\n\n" \
                                 f"Returning to Admin Management..."

                        self.send_message(chat_id, message, parse_mode="MarkdownV2")
                        time.sleep(2)
                        self.handle_manage_admins(chat_id)

                        logger.info(f"Admin {admin_id} removed by {chat_id}")
                    else:
                        message = f"*❌ Admin {admin_id} not found in admin list!*"
                        self.send_message(chat_id, message, parse_mode="MarkdownV2")

                except ValueError:
                    message = "*❌ Invalid admin ID format!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def handle_admin_countries(self, chat_id, message_id=None):
                """Handle manage countries with inline buttons"""
                countries_count = len(self.countries_data)
                enabled_count = sum(1 for country in self.countries_data.values() if country.get('enabled', False))
                total_stock = sum(country.get('stock', 0) for country in self.countries_data.values())

                # Build inline keyboard with existing countries
                keyboard_buttons = []

                if countries_count == 0:
                    message = "*🌍 Country Management*\n\n" \
                             "*No countries configured yet.*\n\n" \
                             "Click 'Add New Country' to add your first country."
                else:
                    message = f"*🌍 Country Management*\n\n" \
                             f"*📊 Total Countries:* {countries_count}\n" \
                             f"*✅ Enabled:* {enabled_count}\n" \
                             f"*📦 Total Stock:* {total_stock}\n\n" \
                             f"*Available Countries:*\n"

                    # List all countries and add as buttons
                    for country_id, data in self.countries_data.items():
                        status = "✅" if data.get('enabled', False) else "❌"
                        name = data.get('name', f'Country {country_id}')
                        flag = data.get('flag', '🌍')
                        stock = data.get('stock', 0)
                        per_otp = data.get('per_otp_earn', 0.002)
                        code = data.get('code', '')
                        message += f"{status} {flag} {name} (+{code}) Stock: {stock} | ${per_otp:.4f}/OTP\n"
                        button_text = f"{flag} {name} +{code}"
                        keyboard_buttons.append([{"text": button_text, "callback_data": f"edit_country_{country_id}"}])

                # Add "Add New Country" button
                keyboard_buttons.append([{"text": "➕ Add New Country", "callback_data": "add_new_country"}])

                # Add "Back to Admin" button
                keyboard_buttons.append([{"text": "🔙 Back to Admin", "callback_data": "back_to_admin"}])

                countries_keyboard = {"inline_keyboard": keyboard_buttons}

                if message_id:
                    self.edit_message(chat_id, message_id, message, countries_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, countries_keyboard, parse_mode="MarkdownV2")

            def handle_add_new_country(self, chat_id, message_id=None):
                """Handle add new country request"""
                self.admin_states[chat_id] = {'action': 'adding_country', 'step': 'name'}

                message = "*🌍 Add New Country*\n\n" \
                         "*Please send the country name*\n\n" \
                         "*Example:* Tanzania, Bangladesh, Kenya\n\n" \
                         "Type 'cancel' to cancel this operation."

                if message_id:
                    self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def handle_quick_add_country(self, chat_id, text):
                """Handle quick country add via /addcountry command
                Format: /addcountry {country_code} {country_name} {flag} {per_otp}
                Example: /addcountry 880 Bangladesh 🇧🇩 0.003
                """
                try:
                    parts = text.split(maxsplit=4)

                    if len(parts) < 5:
                        message = "*❌ Invalid format!*\n\n" \
                                 "*Usage:* `/addcountry {code} {name} {flag} {per_otp}`\n\n" \
                                 "*Example:*\n" \
                                 "`/addcountry 880 Bangladesh 🇧🇩 0.003`\n" \
                                 "`/addcountry 255 Tanzania 🇹🇿 0.005`\n" \
                                 "`/addcountry 254 Kenya 🇰🇪 0.004`\n\n" \
                                 "*After sending this command, upload the numbers file.*"
                        self.send_message(chat_id, message, parse_mode="MarkdownV2")
                        return

                    _, country_code, name, flag, per_otp_str = parts

                    # Validate country code
                    country_code = country_code.strip().replace('+', '')
                    if not country_code.isdigit():
                        message = f"*❌ Invalid country code:* `{country_code}`\n\n*Please use numbers only like:* `880`, `255`, `254`"
                        self.send_message(chat_id, message, parse_mode="MarkdownV2")
                        return

                    # Count existing entries with this country code
                    existing_count = len(self.country_storage.index.get(country_code, []))
                    if existing_count > 0:
                        logger.info(f"Country code +{country_code} already has {existing_count} entries, adding another")

                    try:
                        per_otp = float(per_otp_str)
                    except ValueError:
                        message = f"*❌ Invalid per OTP value:* `{per_otp_str}`\n\n*Please use a number like:* `0.003`"
                        self.send_message(chat_id, message, parse_mode="MarkdownV2")
                        return

                    # Store quick add state - waiting for numbers file
                    self.admin_states[chat_id] = {
                        'action': 'quick_add_country_numbers',
                        'country_code': country_code,
                        'name': name.strip(),
                        'flag': flag.strip(),
                        'per_otp': per_otp
                    }

                    message = f"*✅ Country Details Saved!*\n\n" \
                             f"*🌍 Name:* {name}\n" \
                             f"*🎌 Flag:* {flag}\n" \
                             f"*💰 Per OTP:* ${per_otp:.4f}\n" \
                             f"*🆔 Code:* +{country_code}\n\n" \
                             f"*📁 Now send the numbers file (.txt)*\n" \
                             f"One number per line."

                    cancel_keyboard = {
                        "inline_keyboard": [
                            [{"text": "❌ Cancel", "callback_data": "cancel_quick_add"}]
                        ]
                    }

                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

                except Exception as e:
                    logger.error(f"Error in quick add country: {e}")
                    self.send_message(chat_id, f"*❌ Error:* {str(e)}", parse_mode="MarkdownV2")

            def handle_edit_country(self, chat_id, country_code, message_id=None):
                """Handle edit existing country (country_code param now contains country_id)"""
                country_id = country_code
                if country_id not in self.countries_data:
                    message = f"*❌ Country {country_id} not found!*"
                    if message_id:
                        self.edit_message(chat_id, message_id, message, self.admin_panel_keyboard, parse_mode="MarkdownV2")
                    else:
                        self.send_message(chat_id, message, self.admin_panel_keyboard, parse_mode="MarkdownV2")
                    return

                country_data = self.countries_data[country_id]
                status = "Enabled" if country_data.get('enabled', False) else "Disabled"
                per_otp = country_data.get('per_otp_earn', 0.002)
                numeric_code = country_data.get('code', '')

                edit_keyboard = {
                    "inline_keyboard": [
                        [
                            {"text": "📝 Edit Name", "callback_data": f"edit_name_{country_id}"},
                            {"text": "🎌 Edit Flag", "callback_data": f"edit_flag_{country_id}"}
                        ],
                        [
                            {"text": "💰 Edit Per OTP", "callback_data": f"edit_per_otp_{country_id}"},
                            {"text": "🔄 Toggle Status", "callback_data": f"toggle_status_{country_id}"}
                        ],
                        [{"text": "🗑 Delete Country", "callback_data": f"delete_country_{country_id}"}],
                        [{"text": "🔙 Back to Countries", "callback_data": "admin_countries"}]
                    ]
                }

                message = f"*✏️ Edit Country: {country_data.get('name', 'Unknown')}*\n\n" \
                         f"*🆔 Code:* +{numeric_code}\n" \
                         f"*🔑 ID:* {country_id}\n" \
                         f"*🎌 Flag:* {country_data.get('flag', '🌍')}\n" \
                         f"*📦 Stock:* {country_data.get('stock', 0)}\n" \
                         f"*💰 Per OTP:* ${per_otp:.4f}\n" \
                         f"*📊 Status:* {status}\n\n" \
                         f"*Select what you want to edit:*"

                if message_id:
                    self.edit_message(chat_id, message_id, message, edit_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, edit_keyboard, parse_mode="MarkdownV2")

            def handle_edit_country_name(self, chat_id, country_code, message_id=None):
                """Handle edit country name (country_code param now contains country_id)"""
                country_id = country_code
                self.admin_states[chat_id] = {'action': 'edit_name', 'country_code': country_id, 'message_id': message_id}

                message = f"*✏️ Edit Country Name*\n\n" \
                         f"*Current name:* {self.countries_data[country_id].get('name', 'Unknown')}\n\n" \
                         f"*Please send the new country name:*\n\n" \
                         f"Type 'cancel' to cancel this operation."

                if message_id:
                    self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def handle_edit_country_flag(self, chat_id, country_code, message_id=None):
                """Handle edit country flag (country_code param now contains country_id)"""
                country_id = country_code
                self.admin_states[chat_id] = {'action': 'edit_flag', 'country_code': country_id, 'message_id': message_id}

                message = f"*🎌 Edit Country Flag*\n\n" \
                         f"*Current flag:* {self.countries_data[country_id].get('flag', '🌍')}\n\n" \
                         f"*Please send the new country flag:*\n\n" \
                         f"*Example:* 🇹🇿, 🇧🇩, 🇰🇪\n\n" \
                         f"Type 'cancel' to cancel this operation."

                if message_id:
                    self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def handle_edit_country_per_otp(self, chat_id, country_code, message_id=None):
                """Handle edit country per OTP earning (country_code param now contains country_id)"""
                country_id = country_code
                self.admin_states[chat_id] = {'action': 'edit_per_otp', 'country_code': country_id, 'message_id': message_id}

                current_per_otp = self.countries_data[country_id].get('per_otp_earn', 0.002)
                message = f"*💰 Edit Per OTP Earning*\n\n" \
                         f"*Current per OTP:* ${current_per_otp:.4f}\n\n" \
                         f"*Please send the new per OTP earning amount:*\n\n" \
                         f"*Example:* 0.002, 0.001, 0.005\n\n" \
                         f"Type 'cancel' to cancel this operation."

                if message_id:
                    self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def handle_toggle_country_status(self, chat_id, country_code, message_id=None):
                """Handle toggle country status (country_code param now contains country_id)"""
                country_id = country_code
                if country_id not in self.countries_data:
                    return

                current_status = self.countries_data[country_id].get('enabled', False)
                self.countries_data[country_id]['enabled'] = not current_status
                self.save_countries()

                self.handle_edit_country(chat_id, country_id, message_id)

            def handle_delete_country(self, chat_id, country_code, message_id=None):
                """Handle delete country instantly (country_code param now contains country_id)"""
                country_id = country_code
                if country_id not in self.countries_data:
                    self.answer_callback_query(None, "❌ Country not found!", show_alert=True)
                    return

                country_data = self.countries_data[country_id]
                numeric_code = country_data.get('code', '')
                country_name = country_data.get('name', country_id)

                country_file = self.country_storage._get_country_file(country_id)
                if country_file.exists():
                    os.remove(country_file)
                self.country_storage.remove_from_index(numeric_code, country_id)

                self.countries_data = self.country_storage.list_all_countries(include_numbers=False)

                logger.info(f"Country {country_name} ({country_id}, +{numeric_code}) deleted successfully by admin {chat_id}")

                self.handle_admin_countries(chat_id, message_id)

            def check_channel_membership(self, user_id):
                """Check if user is a member of required channel"""
                try:
                    # 1 channel
                    response1 = self.telegram_session.post(f"{API_URL}/getChatMember", 
                                           data={'chat_id': CHANNEL_INVITE_LINK_ID1, 'user_id': user_id}, 
                                           timeout=10)
                    result = response1.json()


                    if result.get('ok'):
                        status = result.get('result', {}).get('status', 'left')
                        return status in ['creator', 'administrator', 'member']

                except Exception as e:
                    logger.error(f"Error checking channel membership: {e}")

                return False

            def send_verification_required(self, chat_id):
                """Send verification required message"""
                channel_url1 = CHANNEL_INVITE_LINK1

                verify_keyboard = {
                    "inline_keyboard": [
                        [{"text": "📢 Main Channel", "url": channel_url1}],

                        [{"text": "✅ Verify", "callback_data": "verify_membership"}]
                    ]
                }

                message = f"*⚠️ Channel Join Needed!*\n\nPlease join our channel and Click Verify."

                self.send_message(chat_id, message, verify_keyboard, parse_mode="MarkdownV2")

            def generate_phone_number(self, country_id):
                """Generate a phone number for the selected country from uploaded numbers"""
                if country_id not in self.countries_data:
                    return None

                country_info = self.countries_data[country_id]
                country_code = country_info.get('code', '')

                if not country_info.get('enabled', False):
                    return None

                if country_info.get('stock', 0) <= 0:
                    return None

                country_data = self.country_storage.load_country(country_id)
                if country_data and country_data.get('numbers'):
                    available_numbers = country_data.get('numbers', [])
                    if available_numbers:
                        assigned_number = available_numbers.pop(0)

                        country_data['stock'] = len(available_numbers)
                        country_data['numbers'] = available_numbers
                        self.country_storage.save_country(country_id, country_data)

                        self.countries_data[country_id]['stock'] = country_info.get('stock', 1) - 1

                        if assigned_number.startswith(country_code):
                            return f"+{assigned_number}"
                        else:
                            return f"+{country_code}{assigned_number}"

                return None

            def generate_multiple_phone_numbers(self, country_id, count=1):
                """Generate multiple phone numbers for the selected country from uploaded numbers"""
                numbers = []

                if country_id not in self.countries_data:
                    return numbers

                country_info = self.countries_data[country_id]
                country_code = country_info.get('code', '')

                if not country_info.get('enabled', False):
                    return numbers

                if country_info.get('stock', 0) <= 0:
                    return numbers

                country_data = self.country_storage.load_country(country_id)
                if country_data and country_data.get('numbers'):
                    available_numbers = country_data.get('numbers', [])

                    to_assign = min(count, len(available_numbers))

                    for _ in range(to_assign):
                        if available_numbers:
                            assigned_number = available_numbers.pop(0)

                            if assigned_number.startswith(country_code):
                                numbers.append(f"+{assigned_number}")
                            else:
                                numbers.append(f"+{country_code}{assigned_number}")

                    country_data['stock'] = len(available_numbers)
                    country_data['numbers'] = available_numbers
                    self.country_storage.save_country(country_id, country_data)

                if numbers:
                    current_stock = self.countries_data[country_id].get('stock', 0)
                    self.countries_data[country_id]['stock'] = max(0, current_stock - len(numbers))

                return numbers

            def handle_get_number(self, chat_id):
                """Handle Get Number button"""
                # Check maintenance first (except for admins)
                if self.is_maintenance_mode() and not self.is_admin(chat_id):
                    self.send_maintenance_message(chat_id)
                    return

                # Check verification first
                if not self.check_channel_membership(chat_id):
                    self.send_verification_required(chat_id)
                    return

                # Create country selection keyboard
                country_keyboard = {"inline_keyboard": []}

                for country_id, country_data in self.countries_data.items():
                    if country_data.get('enabled', False) and country_data.get('stock', 0) > 0:
                        flag = country_data.get('flag', '🌍')
                        name = country_data.get('name', f'Country {country_id}')
                        stock = country_data.get('stock', 0)
                        code = country_data.get('code', '')
                        button_text = f"{flag} {name} (+{code}) - {stock}"
                        country_keyboard["inline_keyboard"].append([
                            {"text": button_text, "callback_data": f"select_country_{country_id}"}
                        ])

                if not country_keyboard["inline_keyboard"]:
                    message = "*❌ No countries available at the moment.*\n\nPlease try again later."
                    keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")
                    return

                message = "*🌍 Select your country:*"
                self.send_message(chat_id, message, country_keyboard, parse_mode="MarkdownV2")
                logger.info(f"User {chat_id} pressed Get Number")

            def handle_country_selection_callback(self, callback_query_id, chat_id, callback_data, message_id):
                """Handle country selection callback - assigns 3 numbers at once"""
                country_id = callback_data.replace('select_country_', '')

                if country_id not in self.countries_data:
                    self.answer_callback_query(callback_query_id, "❌ Country not found", show_alert=True)
                    return

                country_data = self.countries_data[country_id]
                if country_data.get('stock', 0) <= 0:
                    self.answer_callback_query(callback_query_id, "❌ No stock available", show_alert=True)
                    return

                numbers_per_request = self.system_config.get('numbers_per_request', 3)
                phone_numbers = self.generate_multiple_phone_numbers(country_id, count=numbers_per_request)

                if not phone_numbers:
                    self.answer_callback_query(callback_query_id, "❌ No numbers available", show_alert=True)
                    return

                country_name = country_data.get('name', f'Country {country_id}')
                flag = country_data.get('flag', '🌍')
                remaining_stock = self.countries_data[country_id]['stock']

                # Create keyboard with copy buttons for each number
                change_keyboard = {
                    "inline_keyboard": []
                }

                # Add copy button for each number (using Telegram's native copy_text feature)
                for i, number in enumerate(phone_numbers):
                    pretty_text = f"{flag} {number}"
                    change_keyboard["inline_keyboard"].append([
                        {"text": pretty_text, "copy_text": {"text": number}}
                    ])

                # Add change and view OTP buttons
                change_keyboard["inline_keyboard"].extend([
                    [{"text": "🌍 Change Country", "callback_data": "change_country"}, {"text": "📤 View OTP", "url": otp_group_link}],
                    [{"text": "🔄 Change Numbers", "callback_data": "change_number"}]
                ])

                # Build message with all numbers (each line: flag + formatted number) + info table
                numbers_text = "\n".join([f"{flag} `{num}`" for num in phone_numbers])
                info_text = (
                    "📱 এই নম্বর এ Otp পাঠানোর ৫-১০ সেকেন্ড এর ভিতরে এই বটে ওটিপি আসবে "
                    "+ সাথে সাথে ওটিপি গ্রুপেও পাবেন যে কোন দেশের লাইভ ট্রাফিক দেখার জন্য "
                    "ওটিপি গুরুপে ভিজিট করুন 🥰"
                )
                message = (
                    f"*{flag} {country_name} Numbers Assigned:*\n\n"
                    f"{info_text}\n\n"
                    f"{numbers_text}\n\n"
                    f"*Waiting for OTP...*"
                )

                try:
                    payload = {
                        'chat_id': chat_id,
                        'message_id': message_id,
                        'text': self.escape_mdv2(message),
                        'parse_mode': 'MarkdownV2',
                        'reply_markup': json.dumps(change_keyboard)
                    }
                    response = self.telegram_session.post(f"{API_URL}/editMessageText", data=payload, timeout=1)
                    if not response.json().get('ok'):
                        self.send_message(chat_id, message, change_keyboard, parse_mode="MarkdownV2")
                except Exception as e:
                    logger.error(f"Error editing message: {e}")
                    self.send_message(chat_id, message, change_keyboard, parse_mode="MarkdownV2")

                # Store the assigned numbers for change number feature
                user_id_str = str(chat_id)
                if user_id_str not in self.users_data:
                    self.users_data[user_id_str] = {}

                # Store all assigned numbers
                self.users_data[user_id_str]['last_assigned_numbers'] = phone_numbers
                self.users_data[user_id_str]['last_assigned_number'] = phone_numbers[0] if phone_numbers else None
                self.users_data[user_id_str]['last_country'] = country_id
                self.users_data[user_id_str]['last_message_id'] = message_id
                self.users_data[user_id_str]['last_number_time'] = time.time()

                for phone_number in phone_numbers:
                    self.check_immediate_otp_for_number(chat_id, phone_number)

                current_count = self.users_data[user_id_str].get('numbers_assigned', 0)
                self.users_data[user_id_str]['numbers_assigned'] = current_count + len(phone_numbers)

                self.save_users()

                self.answer_callback_query(callback_query_id, f"✅ {len(phone_numbers)} {country_name} numbers assigned!")
                logger.info(f"User {chat_id} received {len(phone_numbers)} numbers for country {country_id} (Stock: {remaining_stock})")

            def handle_change_number_callback(self, callback_query_id, chat_id, message_id):
                """Handle change number callback - generate new number from same country"""
                user_id_str = str(chat_id)

                # CONFIGURABLE COOLDOWN - BLOCK NUMBER CHANGES WITHIN COOLDOWN SECONDS
                cooldown_seconds = self.system_config.get('cooldown_seconds', 6)
                if user_id_str in self.users_data:
                    last_number_time = self.users_data[user_id_str].get('last_number_time', 0)
                    current_time = time.time()
                    time_elapsed = current_time - last_number_time

                    if time_elapsed < cooldown_seconds:
                        remaining = int(cooldown_seconds - time_elapsed)
                        self.answer_callback_query(
                            callback_query_id,
                            f"⏳ Wait {remaining} seconds before changing number!",
                            show_alert=True
                        )
                        return

                last_country = None

                if user_id_str in self.users_data:
                    last_country = self.users_data[user_id_str].get('last_country', None)

                if last_country and last_country in self.countries_data and self.countries_data[last_country].get('enabled'):
                    country_info = self.countries_data[last_country]
                    country_name = country_info.get('name', f'Country {last_country}')
                    flag = country_info.get('flag', '🌍')
                else:
                    # Country not found or disabled
                    self.answer_callback_query(callback_query_id, "❌ Country not available", show_alert=True)
                    return

                # First, show "changing" animation message
                changing_keyboard = {
                    "inline_keyboard": [
                        [{"text": "⏳ Changing...", "callback_data": "changing_in_progress"}]
                    ]
                }

                changing_message = f"*{flag} {country_name} Numbers:*\n*🔄 Changing numbers...*\n\nPlease wait..."

                try:
                    payload = {
                        'chat_id': chat_id,
                        'message_id': message_id,
                        'text': self.escape_mdv2(changing_message),
                        'parse_mode': 'MarkdownV2',
                        'reply_markup': json.dumps(changing_keyboard)
                    }
                    self.telegram_session.post(f"{API_URL}/editMessageText", data=payload, timeout=2)
                except Exception as e:
                    logger.error(f"Error showing changing animation: {e}")

                # Wait for animation effect
                time.sleep(0)

                # Generate 3 new numbers from uploaded file
                numbers_per_request = self.system_config.get('numbers_per_request', 3)
                phone_numbers = self.generate_multiple_phone_numbers(last_country, count=numbers_per_request)

                if not phone_numbers:
                    # No numbers available from file
                    self.answer_callback_query(callback_query_id, "❌ No more numbers available for this country", show_alert=True)
                    return

                # Create keyboard with copy buttons for each number
                change_keyboard = {
                    "inline_keyboard": []
                }

                # Add copy button for each number (using Telegram's native copy_text feature)
                for i, number in enumerate(phone_numbers):
                    pretty_text = f"{flag} {number}"
                    change_keyboard["inline_keyboard"].append([
                        {"text": pretty_text, "copy_text": {"text": number}}
                    ])

                # Add change and view OTP buttons
                change_keyboard["inline_keyboard"].extend([
                    [{"text": "🌍 Change Country", "callback_data": "change_country"}, {"text": "📤 View OTP", "url": otp_group_link}],
                    [{"text": "🔄 Change Numbers", "callback_data": "change_number"}]
                ])

                # Build message with all numbers (each line: flag + formatted number) + info table
                numbers_text = "\n".join([f"{flag} `{num}`" for num in phone_numbers])
                info_text = (
                    "📱 এই নম্বর এ Otp পাঠানোর ৫-১০ সেকেন্ড এর ভিতরে এই বটে ওটিপি আসবে "
                    "+ সাথে সাথে ওটিপি গ্রুপেও পাবেন যে কোন দেশের লাইভ ট্রাফিক দেখার জন্য "
                    "ওটিপি গুরুপে ভিজিট করুন 🥰"
                )
                message = (
                    f"*{flag} {country_name} Numbers Assigned:*\n\n"
                    f"{info_text}\n\n"
                    f"{numbers_text}\n\n"
                    f"*Waiting for OTP...*"
                )

                try:
                    payload = {
                        'chat_id': chat_id,
                        'message_id': message_id,
                        'text': self.escape_mdv2(message),
                        'parse_mode': 'MarkdownV2',
                        'reply_markup': json.dumps(change_keyboard)
                    }
                    response = self.telegram_session.post(f"{API_URL}/editMessageText", data=payload, timeout=1)
                    if not response.json().get('ok'):
                        self.send_message(chat_id, message, change_keyboard, parse_mode="MarkdownV2")
                except Exception as e:
                    logger.error(f"Error editing message: {e}")
                    self.send_message(chat_id, message, change_keyboard, parse_mode="MarkdownV2")

                # Store the new assigned numbers
                if user_id_str not in self.users_data:
                    self.users_data[user_id_str] = {}
                self.users_data[user_id_str]['last_assigned_numbers'] = phone_numbers
                self.users_data[user_id_str]['last_assigned_number'] = phone_numbers[0] if phone_numbers else None
                self.users_data[user_id_str]['last_message_id'] = message_id
                self.users_data[user_id_str]['last_number_time'] = time.time()
                self.save_users()

                # Immediately check for any existing OTPs for these numbers
                for phone_number in phone_numbers:
                    self.check_immediate_otp_for_number(chat_id, phone_number)

                self.answer_callback_query(callback_query_id, f"🔄 {len(phone_numbers)} new numbers generated!")
                logger.info(f"User {chat_id} got {len(phone_numbers)} new numbers for same country {last_country}")

            def handle_copy_number_callback(self, callback_query_id, chat_id, callback_data):
                """Handle copy number callback - send number as copyable message"""
                user_id_str = str(chat_id)

                try:
                    # Extract the number index from callback_data
                    number_index = int(callback_data.replace('copy_number_', ''))

                    # Get the stored numbers for this user
                    if user_id_str in self.users_data:
                        assigned_numbers = self.users_data[user_id_str].get('last_assigned_numbers', [])

                        if number_index < len(assigned_numbers):
                            number = assigned_numbers[number_index]
                            # Send the number as a separate message that can be easily copied
                            copy_message = f"`{number}`"
                            self.send_message(chat_id, copy_message, parse_mode="MarkdownV2")
                            self.answer_callback_query(callback_query_id, "📋 Number sent! Tap to copy")
                        else:
                            self.answer_callback_query(callback_query_id, "❌ Number not found", show_alert=True)
                    else:
                        self.answer_callback_query(callback_query_id, "❌ No numbers assigned", show_alert=True)
                except Exception as e:
                    logger.error(f"Error handling copy number callback: {e}")
                    self.answer_callback_query(callback_query_id, "❌ Error copying number", show_alert=True)

            def handle_change_country_callback(self, callback_query_id, chat_id, message_id):
                """Handle change country callback"""
                # CONFIGURABLE COOLDOWN - BLOCK COUNTRY CHANGES WITHIN COOLDOWN SECONDS
                cooldown_seconds = self.system_config.get('cooldown_seconds', 6)
                user_id_str = str(chat_id)
                if user_id_str in self.users_data:
                    last_number_time = self.users_data[user_id_str].get('last_number_time', 0)
                    current_time = time.time()
                    time_elapsed = current_time - last_number_time

                    if time_elapsed < cooldown_seconds:
                        remaining = int(cooldown_seconds - time_elapsed)
                        self.answer_callback_query(
                            callback_query_id,
                            f"⏳ Wait {remaining} seconds before changing country!",
                            show_alert=True
                        )
                        return

                # Create country selection keyboard
                country_keyboard = {"inline_keyboard": []}

                for country_id, country_data in self.countries_data.items():
                    if country_data.get('enabled', False) and country_data.get('stock', 0) > 0:
                        flag = country_data.get('flag', '🌍')
                        name = country_data.get('name', f'Country {country_id}')
                        stock = country_data.get('stock', 0)
                        code = country_data.get('code', '')
                        button_text = f"{flag} {name} (+{code}) - {stock}"
                        country_keyboard["inline_keyboard"].append([
                            {"text": button_text, "callback_data": f"select_country_{country_id}"}
                        ])

                message = "*🌍 Select your country:*"

                try:
                    payload = {
                        'chat_id': chat_id,
                        'message_id': message_id,
                        'text': self.escape_mdv2(message),
                        'parse_mode': 'MarkdownV2',
                        'reply_markup': json.dumps(country_keyboard)
                    }
                    response = self.telegram_session.post(f"{API_URL}/editMessageText", data=payload, timeout=1)
                    if not response.json().get('ok'):
                        self.send_message(chat_id, message, country_keyboard, parse_mode="MarkdownV2")
                except Exception as e:
                    logger.error(f"Error editing message: {e}")
                    self.send_message(chat_id, message, country_keyboard, parse_mode="MarkdownV2")

                self.answer_callback_query(callback_query_id, "🌍 Select new country")
                logger.info(f"User {chat_id} requested to change country")

            def handle_show_otp_groups(self, callback_query_id, chat_id, message_id):
                """Show available OTP groups"""
                if not self.groups_data:
                    self.answer_callback_query(callback_query_id, "❌ No OTP groups configured yet", show_alert=True)
                    return

                # Create groups list message
                groups_message = "*📱 OTP Groups:*\n\n"
                for group_id, group_data in self.groups_data.items():
                    group_name = group_data.get('name', f'Group {group_id}')
                    groups_message += f"*🔹 {group_name}*\n"

                # Create back button
                back_keyboard = {
                    "inline_keyboard": [
                        [{"text": "🔙 Back", "callback_data": "back_to_number"}]
                    ]
                }

                try:
                    payload = {
                        'chat_id': chat_id,
                        'message_id': message_id,
                        'text': self.escape_mdv2(groups_message),
                        'parse_mode': 'MarkdownV2',
                        'reply_markup': json.dumps(back_keyboard)
                    }
                    self.telegram_session.post(f"{API_URL}/editMessageText", data=payload, timeout=1)
                except Exception as e:
                    logger.error(f"Error showing OTP groups: {e}")
                    self.send_message(chat_id, groups_message, back_keyboard, parse_mode="MarkdownV2")

                self.answer_callback_query(callback_query_id, "📱 OTP Groups Listed")
                logger.info(f"User {chat_id} viewed OTP groups")

            def handle_back_to_number(self, callback_query_id, chat_id, message_id):
                """Go back to number display"""
                user_id_str = str(chat_id)
                if user_id_str not in self.users_data:
                    return

                user_data = self.users_data[user_id_str]
                phone_number = user_data.get('last_assigned_number', '?')
                last_country = user_data.get('last_country', None)

                if last_country and last_country in self.countries_data:
                    country_info = self.countries_data[last_country]
                    country_name = country_info.get('name', f'Country {last_country}')
                    flag = country_info.get('flag', '🌍')
                else:
                    country_name = f'Country {last_country}'
                    flag = '🌍'

                change_keyboard = {
                    "inline_keyboard": [
                        [{"text": "🌍 Change Country", "callback_data": "change_country"}, {"text": "📤 View OTP", "url": otp_group_link}],
                        [{"text": "🔄 Change Number", "callback_data": "change_number"}]
                    ]
                }

                message = f"*{flag} {country_name} Number Assigned:*\n`{phone_number}`\n\n*Waiting for OTP...*"

                try:
                    payload = {
                        'chat_id': chat_id,
                        'message_id': message_id,
                        'text': self.escape_mdv2(message),
                        'parse_mode': 'MarkdownV2',
                        'reply_markup': json.dumps(change_keyboard)
                    }
                    self.telegram_session.post(f"{API_URL}/editMessageText", data=payload, timeout=1)
                except Exception as e:
                    logger.error(f"Error going back: {e}")

                self.answer_callback_query(callback_query_id)

            def handle_verify_callback(self, callback_query_id, chat_id, user_name):
                """Handle membership verification callback"""
                if self.check_channel_membership(chat_id):
                    # User is verified - update their status
                    user_id_str = str(chat_id)
                    if user_id_str not in self.users_data:
                        self.users_data[user_id_str] = {}
                    self.users_data[user_id_str]['verified'] = True
                    self.save_users()

                    message = "*✅ Verification Successful!*\n\nWelcome! You can now use all bot features."
                    keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

                    self.answer_callback_query(callback_query_id, "✅ Verified successfully!")
                    logger.info(f"✅ User {chat_id} marked as verified in database")
                else:
                    self.answer_callback_query(callback_query_id, "❌ Please join the channel first!", show_alert=True)

            def handle_start_command(self, chat_id, user_name, username, referral_id):
                """Handle /start command"""
                user_id_str = str(chat_id)
                is_new_user = user_id_str not in self.users_data

                # Check if user exists
                if is_new_user:
                    self.users_data[user_id_str] = {
                        'first_name': user_name,
                        'username': username,
                        'join_date': datetime.now().isoformat(),
                        'verified': False,
                        'balance_usd': 0.0,
                        'numbers_assigned': 0,
                        'referral_code': referral_id or 'none',
                        'referrals_count': 0
                    }

                    # Process referral if exists and user is new
                    if referral_id and referral_id.startswith('ref_'):
                        referrer_id = referral_id.replace('ref_', '')
                        logger.info(f"Processing referral: {referral_id} -> referrer: {referrer_id}")

                        if referrer_id in self.users_data:
                            # Use dynamic per refer amount from system config
                            refer_amount = self.system_config.get('per_refer', 0.0000)
                            old_balance = self.users_data[referrer_id].get('balance_usd', 0.0)
                            old_referrals = self.users_data[referrer_id].get('referrals_count', 0)

                            self.users_data[referrer_id]['balance_usd'] = old_balance + refer_amount
                            self.users_data[referrer_id]['referrals_count'] = old_referrals + 1

                            # Send notification to referrer
                            current_time = datetime.now().strftime('%Y-%m-%d %I:%M:%S')
                            notification_message = f"*🎉 New Referral Bonus!*\n\n" \
                                                 f"*👤 New User:* {user_name}\n" \
                                                 f"*💰 Bonus:* ${refer_amount:.2f} (≈{refer_amount * 110:.0f} BDT)\n" \
                                                 f"*🕐 Time:* {current_time}\n\n" \
                                                 f"*Total Referrals:* {old_referrals + 1}"

                            try:
                                self.send_message(int(referrer_id), notification_message, parse_mode="MarkdownV2")
                                logger.info(f"✅ Referral notification sent to {referrer_id}")
                            except Exception as e:
                                logger.error(f"❌ Failed to send referral notification: {e}")

                            logger.info(f"Referral processed: User {referrer_id} earned ${refer_amount:.2f} USDT for referring {user_id_str} (Balance: ${old_balance:.4f} -> ${old_balance + refer_amount:.4f})")
                        else:
                            logger.warning(f"Referrer {referrer_id} not found in users_data")

                    self.save_users()

                # Check verification status
                if not self.check_channel_membership(chat_id):
                    self.send_verification_required(chat_id)
                    return

                # Mark as verified if they are
                if not self.users_data[user_id_str].get('verified', False):
                    self.users_data[user_id_str]['verified'] = True
                    self.save_users()

                welcome_text = (
                    f"━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"✨ ||*Welcome!* {user_name}|| ✨\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
                    f"🌟 *Welcome to @{self.bot_username}!*\n\n"
                    f"📱 *Our Services:*\n"
                    f"├ 🔢 Get Numbers — Receive OTP Instantly\n"
                    f"├ 💰 Check Balance & Withdraw Anytime\n"
                    f"├ 🌍 Numbers Available From Many Countries\n"
                    f"└ 🎁 Refer Friends & Earn Rewards\n\n"
                    f"⚡ *Fast & Reliable Service!*\n"
                    f"💎 *Best Price, Best Quality!*\n\n"
                    f"👇 *Tap the buttons below to get started:*\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━"
                )

                keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                self.send_message(chat_id, welcome_text, keyboard, parse_mode="MarkdownV2")

                logger.info(f"Admin {chat_id} ({user_name}) started the bot" if self.is_admin(chat_id) else f"User {chat_id} ({user_name}) started the bot")

            def handle_balance(self, chat_id):
                """Handle Balance button"""
                # Check maintenance first (except for admins)
                if self.is_maintenance_mode() and not self.is_admin(chat_id):
                    self.send_maintenance_message(chat_id)
                    return

                if not self.check_channel_membership(chat_id):
                    self.send_verification_required(chat_id)
                    return

                user_id_str = str(chat_id)
                user_data = self.users_data.get(user_id_str, {})
                balance = user_data.get('balance_usd', 0.0)
                referrals = user_data.get('referrals_count', 0)

                # Convert USD to BDT (approximate rate 1 USD = 110 BDT)
                balance_bdt = balance * 110

                # Create referral link using automatically detected username
                referral_link = f"https://t.me/{self.bot_username}?start=ref_{chat_id}"

                message = f"*💰 Balance:* ${balance:.4f} ≈ {balance_bdt:.0f} BDT\n" \
                         f"*🔗 Referral Link:* `{referral_link}`\n" \
                         f"*👥 Referrals:* {referrals}\n" \
                         f"*🎁 Per Refer Earn:* ${self.system_config.get('per_refer', 0.0000):.4f}"

                # Send with MarkdownV2 parse mode to make referral link copyable
                try:
                    payload = {
                        'chat_id': chat_id,
                        'text': self.escape_mdv2(message),
                        'parse_mode': 'MarkdownV2',
                        'reply_markup': json.dumps(self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard)
                    }
                    response = self.telegram_session.post(f"{API_URL}/sendMessage", data=payload, timeout=5)
                except Exception as e:
                    logger.error(f"Error sending balance message with markdown: {e}")
                    # Fallback to regular message
                    keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

                logger.info(f"User {chat_id} checked balance")

            def handle_withdraw(self, chat_id):
                """Handle Withdraw button"""
                # Check maintenance first (except for admins)
                if self.is_maintenance_mode() and not self.is_admin(chat_id):
                    self.send_maintenance_message(chat_id)
                    return

                if not self.check_channel_membership(chat_id):
                    self.send_verification_required(chat_id)
                    return

                user_id_str = str(chat_id)
                balance = self.users_data.get(user_id_str, {}).get('balance_usd', 0.0)

                min_withdraw = self.system_config.get('min_withdraw', 0.0001)
                if balance < min_withdraw:
                    message = f"*❌ You need at least ${min_withdraw:.2f} to withdraw.*"

                    keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    # Show withdrawal options
                    message = f"*💸 Withdrawal Options*\n\n" \
                             f"*💰 Balance:* ${balance:.4f} (≈{balance * 110:.0f} BDT)\n\n" \
                             f"*Select withdrawal method:*"

                    # Create withdrawal options keyboard
                    withdraw_keyboard = {
                        "inline_keyboard": [
                            [{"text": "🏦 bKash", "callback_data": "withdraw_bkash"}, {"text": "📱 Nagad", "callback_data": "withdraw_nagad"}],
                            [{"text": "💎 USDT (TRC20)", "callback_data": "withdraw_usdt"}],
                            [{"text": "🔙 Back", "callback_data": "back_to_main"}]
                        ]
                    }

                    self.send_message(chat_id, message, withdraw_keyboard, parse_mode="MarkdownV2")

                logger.info(f"User {chat_id} checked withdraw - Balance: ${balance:.2f}")

            def handle_status(self, chat_id):
                """Handle Status button with assigned number and OTP history"""
                # Check maintenance first (except for admins)
                if self.is_maintenance_mode() and not self.is_admin(chat_id):
                    self.send_maintenance_message(chat_id)
                    return

                if not self.check_channel_membership(chat_id):
                    self.send_verification_required(chat_id)
                    return

                user_id_str = str(chat_id)
                user_data = self.users_data.get(user_id_str, {})

                balance = user_data.get('balance_usd', 0.0)
                numbers_assigned = user_data.get('numbers_assigned', 0)
                join_date = user_data.get('join_date', 'Unknown')
                verified = "✅ Verified" if user_data.get('verified', False) else "❌ Not Verified"
                last_assigned_number = user_data.get('last_assigned_number', None)
                recent_otps = user_data.get('recent_otps', [])

                try:
                    join_date_formatted = datetime.fromisoformat(join_date).strftime('%Y-%m-%d')
                except:
                    join_date_formatted = 'Unknown'

                # Build simplified status message
                if last_assigned_number:
                    message = f"*📱 Your Number:* `{last_assigned_number}`\n\n"
                else:
                    message = f"*📱 Your Number:* None assigned yet\n\n"

                # Add recent OTPs section - only for current number
                current_number_otps = []
                if recent_otps and last_assigned_number:
                    # Filter OTPs for the current assigned number only
                    for otp_entry in recent_otps:
                        if otp_entry.get('number') == last_assigned_number:
                            current_number_otps.append(otp_entry)

                if current_number_otps:
                    message += f"*🧾 Recent OTPs:*\n"
                    for otp_entry in current_number_otps[-5:]:  # Show last 5 OTPs for current number
                        otp_code = otp_entry.get('code', 'N/A')
                        message += f"`{otp_code}`\n"
                else:
                    message += f"*🧾 Recent OTPs:* None yet"

                # Send with MarkdownV2 parse mode to make numbers copyable
                try:
                    payload = {
                        'chat_id': chat_id,
                        'text': self.escape_mdv2(message),
                        'parse_mode': 'MarkdownV2',
                        'reply_markup': json.dumps(self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard)
                    }
                    response = self.telegram_session.post(f"{API_URL}/sendMessage", data=payload, timeout=2)
                except Exception as e:
                    logger.error(f"Error sending status with markdown: {e}")
                    # Fallback to regular message
                    keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

                logger.info(f"User {chat_id} checked status")

            def add_otp_to_user(self, chat_id, otp_code):
                """Add OTP to user's recent OTPs list"""
                user_id_str = str(chat_id)
                if user_id_str not in self.users_data:
                    return

                if 'recent_otps' not in self.users_data[user_id_str]:
                    self.users_data[user_id_str]['recent_otps'] = []

                # Create OTP entry with timestamp
                otp_entry = {
                    'code': otp_code,
                    'time': datetime.now().isoformat(),
                    'number': self.users_data[user_id_str].get('last_assigned_number', 'Unknown')
                }

                # Add to beginning of list and keep only last 10 OTPs
                self.users_data[user_id_str]['recent_otps'].insert(0, otp_entry)
                if len(self.users_data[user_id_str]['recent_otps']) > 10:
                    self.users_data[user_id_str]['recent_otps'] = self.users_data[user_id_str]['recent_otps'][:10]

                self.save_users()
                logger.info(f"Added OTP {otp_code} for user {chat_id}")

            # ========== OTP PROVIDER INTEGRATION (Seven1tel) ==========

            def load_already_sent_otps(self):
                """Load already processed OTP records"""
                if os.path.exists("already_sent.json"):
                    try:
                        with open("already_sent.json", "r") as f:
                            return set(json.load(f))
                    except:
                        return set()
                return set()

            def save_already_sent_otps(self):
                """Save processed OTP records"""
                try:
                    with open("already_sent.json", "w") as f:
                        json.dump(list(self.already_sent_otps), f)
                except Exception as e:
                    logger.error(f"Error saving already sent OTPs: {e}")

            def get_country_by_number(self, number):
                """Get country name and flag from phone number"""
                try:
                    parsed_number = phonenumbers.parse("+" + number, None)
                    country_code = phonenumbers.region_code_for_number(parsed_number)
                    if country_code:
                        country = pycountry.countries.get(alpha_2=country_code)
                        if country:
                            country_name = country.name
                            flag = ''.join([chr(127397 + ord(c)) for c in country_code])
                            return country_name, flag
                    return 'Unknown', '🌐'
                except:
                    return 'Unknown', '🌐'

            def otp_login(self, provider_key=None):
                """Login to OTP provider - supports multiple provider types"""
                try:
                    if provider_key is None:
                        provider_key = self.active_provider

                    providers = self.system_config.get('otp_providers', {})
                    pconfig = providers.get(provider_key, {})
                    provider_name = pconfig.get('name', provider_key)

                    base_url = pconfig.get('base_url', '')
                    login_page_url = base_url + pconfig.get('login_page', '')
                    login_post_url = base_url + pconfig.get('login_post', '')
                    username = pconfig.get('username', '')
                    password = pconfig.get('password', '')

                    session = self._get_provider_session(provider_key)

                    logger.info(f"Attempting login to {provider_name}...")

                    session.headers.update({
                        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
                        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                        'Accept-Language': 'en-US,en;q=0.5',
                        'Accept-Encoding': 'gzip, deflate',
                        'Connection': 'keep-alive',
                        'Upgrade-Insecure-Requests': '1'
                    })

                    try:
                        resp = session.get(login_page_url, timeout=20)
                        logger.info(f"{provider_name} login page status: {resp.status_code}")
                    except requests.exceptions.ConnectionError as e:
                        logger.error(f"{provider_name} connection failed - server unreachable: {e}")
                        return False
                    except requests.exceptions.Timeout:
                        logger.error(f"{provider_name} connection timeout - server not responding")
                        return False

                    if resp.status_code == 403:
                        logger.warning(f"{provider_name} returned 403 - possible rate limiting or IP block")
                        logger.info("Waiting 10 seconds before retry...")
                        time.sleep(10)
                        session = create_http_session(retries=2, pool_connections=5, pool_maxsize=10)
                        session.headers.update({
                            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
                        })
                        self._set_provider_session(provider_key, session)
                        try:
                            resp = session.get(login_page_url, timeout=20)
                            logger.info(f"{provider_name} login page retry status: {resp.status_code}")
                        except Exception as e:
                            logger.error(f"{provider_name} retry failed: {e}")
                            return False

                    if resp.status_code not in [200, 302]:
                        logger.error(f"{provider_name} login page failed with status: {resp.status_code}")
                        return False

                    captcha_patterns = [
                        r'What is (\d+) \+ (\d+)',
                        r'(\d+) \+ (\d+) = ?',
                        r'(\d+)\+(\d+)=?',
                        r'What is (\d+) plus (\d+)',
                        r'Calculate (\d+) \+ (\d+)',
                        r'(\d+) plus (\d+)',
                        r'Sum of (\d+) and (\d+)'
                    ]

                    captcha_answer = None
                    for pattern in captcha_patterns:
                        match = re.search(pattern, resp.text, re.IGNORECASE)
                        if match:
                            num1, num2 = int(match.group(1)), int(match.group(2))
                            captcha_answer = num1 + num2
                            logger.info(f"{provider_name} captcha solved: {num1} + {num2} = {captcha_answer}")
                            break

                    payload = {
                        "username": username,
                        "password": password,
                    }

                    if captcha_answer is not None:
                        payload["capt"] = captcha_answer
                    else:
                        logger.info(f"{provider_name} - no captcha found, proceeding without it")

                    headers = {
                        "Content-Type": "application/x-www-form-urlencoded",
                        "Referer": login_page_url
                    }

                    try:
                        resp = session.post(login_post_url, data=payload, headers=headers, timeout=20)
                    except Exception as e:
                        logger.error(f"{provider_name} login POST failed: {e}")
                        return False

                    success_indicators = ["dashboard", "logout", "welcome", "home", "panel", "agent"]
                    if any(indicator in resp.text.lower() for indicator in success_indicators):
                        logger.info(f"{provider_name} login successful")
                        # After successful login, try to refresh dynamic sesskey (if needed for this provider)
                        self._update_provider_sesskey(provider_key)
                        return True
                    else:
                        error_indicators = ["invalid", "wrong", "error", "failed", "incorrect"]
                        for indicator in error_indicators:
                            if indicator in resp.text.lower():
                                logger.error(f"{provider_name} login failed - {indicator} credentials")
                                break
                        else:
                            logger.error(f"{provider_name} login failed - no success indicator found")
                            logger.debug(f"Response snippet: {resp.text[:300]}")
                        return False

                except Exception as e:
                    logger.error(f"[{provider_key}] login error: {e}")
                    return False

            def _get_provider_session(self, provider_key):
                """Get or create HTTP session for a specific provider"""
                if provider_key not in self.provider_monitors:
                    self.provider_monitors[provider_key] = {
                        'session': create_http_session(retries=2, pool_connections=5, pool_maxsize=10),
                        'active': False,
                        'thread': None
                    }
                    self.provider_monitors[provider_key]['session'].headers.update({"User-Agent": "Mozilla/5.0"})
                return self.provider_monitors[provider_key]['session']

            def _set_provider_session(self, provider_key, session):
                """Set HTTP session for a specific provider"""
                if provider_key not in self.provider_monitors:
                    self.provider_monitors[provider_key] = {'session': session, 'active': False, 'thread': None}
                else:
                    self.provider_monitors[provider_key]['session'] = session

            def _update_provider_sesskey(self, provider_key):
                """Fetch and cache dynamic sesskey for providers that require it (e.g., Number Panel client stats)."""
                try:
                    providers = self.system_config.get('otp_providers', {})
                    pconfig = providers.get(provider_key, {})
                    provider_name = pconfig.get('name', provider_key)
                    base_url = pconfig.get('base_url', '')

                    # Only try to resolve sesskey for Number Panel style providers
                    if provider_key != 'numberpanel' and 'number panel' not in str(provider_name).lower():
                        return

                    if not base_url:
                        return

                    # Number Panel client stats page (where sesskey is usually embedded in HTML/JS)
                    stats_url = base_url + "/NumberPanel/client/SMSCDRStats"
                    session = self._get_provider_session(provider_key)
                    resp = session.get(stats_url, timeout=20)

                    if resp.status_code != 200:
                        logger.warning(f"[{provider_name}] failed to load stats page for sesskey (status {resp.status_code})")
                        return

                    html = resp.text

                    # Try common patterns where sesskey appears in the page/JS
                    sesskey_match = re.search(r"sesskey[\"']?\s*[:=]\s*[\"']([A-Za-z0-9+/=]+)[\"']", html)
                    if not sesskey_match:
                        sesskey_match = re.search(r"sesskey=([A-Za-z0-9+/=]+)", html)

                    if sesskey_match:
                        sesskey = sesskey_match.group(1)
                        self.provider_sesskeys[provider_key] = sesskey
                        logger.info(f"[{provider_name}] dynamic sesskey updated")
                    else:
                        logger.warning(f"[{provider_name}] could not find sesskey on stats page")
                except Exception as e:
                    logger.error(f"[{provider_key}] error updating sesskey: {e}")

            def build_otp_api_url(self, provider_key=None):
                """Build API URL for fetching SMS data.

                For Number Panel we mirror the browser/cURL request including dynamic sesskey.
                """
                if provider_key is None:
                    provider_key = self.active_provider

                pconfig = self.system_config.get('otp_providers', {}).get(provider_key, {})
                provider_name = pconfig.get('name', provider_key)
                base_url = pconfig.get('base_url', '')
                data_url = base_url + pconfig.get('data_url', '')

                # Use today's date for the range (similar to your cURL example)
                today = datetime.today().strftime("%Y-%m-%d")

                # Special handling for Number Panel client stats (matches your provided cURL)
                if provider_key == 'numberpanel' or 'number panel' in str(provider_name).lower():
                    # Ensure we have a fresh sesskey
                    sesskey = self.provider_sesskeys.get(provider_key)
                    if not sesskey:
                        self._update_provider_sesskey(provider_key)
                        sesskey = self.provider_sesskeys.get(provider_key, "")

                    query = (
                        f"fdate1={today}%2000:00:00&fdate2={today}%2023:59:59&"
                        "frange=&fnum=&fcli=&fgdate=&fgmonth=&fgrange=&fgnumber=&fgcli=&fg=0&"
                        f"sesskey={sesskey}&"
                        "sEcho=2&iColumns=7&sColumns=%2C%2C%2C%2C%2C%2C%2C&iDisplayStart=0&iDisplayLength=-1&"
                        "mDataProp_0=0&sSearch_0=&bRegex_0=false&bSearchable_0=true&bSortable_0=true&"
                        "mDataProp_1=1&sSearch_1=&bRegex_1=false&bSearchable_1=true&bSortable_1=true&"
                        "mDataProp_2=2&sSearch_2=&bRegex_2=false&bSearchable_2=true&bSortable_2=true&"
                        "mDataProp_3=3&sSearch_3=&bRegex_3=false&bSearchable_3=true&bSortable_3=true&"
                        "mDataProp_4=4&sSearch_4=&bRegex_4=false&bSearchable_4=true&bSortable_4=true&"
                        "mDataProp_5=5&sSearch_5=&bRegex_5=false&bSearchable_5=true&bSortable_5=true&"
                        "mDataProp_6=6&sSearch_6=&bRegex_6=false&bSearchable_6=true&bSortable_6=true"
                    )
                    return f"{data_url}?{query}"

                # Default (legacy) behaviour for other providers
                start_date = "2026-01-01"
                end_date = "2027-01-01"
                return (
                    f"{data_url}?fdate1={start_date}%2000:00:00&fdate2={end_date}%2023:59:59&"
                    "frange=&fclient=&fnum=&fcli=&fgdate=&fgmonth=&fgrange=&fgclient=&fgnumber=&fgcli=&fg=0&"
                    "sEcho=1&iColumns=9&sColumns=%2C%2C%2C%2C%2C%2C%2C%2C&iDisplayStart=0&iDisplayLength=25&"
                    "mDataProp_0=0&sSearch_0=&bRegex_0=false&bSearchable_0=true&bSortable_0=true&"
                    "mDataProp_1=1&sSearch_1=&bRegex_1=false&bSearchable_1=true&bSortable_1=true&"
                    "mDataProp_2=2&sSearch_2=&bRegex_2=false&bSearchable_2=true&bSortable_2=true&"
                    "mDataProp_3=3&sSearch_3=&bRegex_3=false&bSearchable_3=true&bSortable_3=true&"
                    "mDataProp_4=4&sSearch_4=&bRegex_4=false&bSearchable_4=true&bSortable_4=true&"
                    "mDataProp_5=5&sSearch_5=&bRegex_5=false&bSearchable_5=true&bSortable_5=true&"
                    "mDataProp_6=6&sSearch_6=&bRegex_6=false&bSearchable_6=true&bSortable_6=true&"
                    "mDataProp_7=7&sSearch_7=&bRegex_7=false&bSearchable_7=true&bSortable_7=true&"
                    "mDataProp_8=8&sSearch_8=&bRegex_8=false&bSearchable_8=true&bSortable_8=false&"
                    "sSearch=&bRegex=false&iSortCol_0=0&sSortDir_0=desc&iSortingCols=1"
                )

            def fetch_otp_data(self, provider_key=None):
                """Fetch SMS data from OTP provider API"""
                if provider_key is None:
                    provider_key = self.active_provider

                pconfig = self.system_config.get('otp_providers', {}).get(provider_key, {})
                provider_name = pconfig.get('name', provider_key)
                base_url = pconfig.get('base_url', '')

                url = self.build_otp_api_url(provider_key)
                session = self._get_provider_session(provider_key)
                headers = {
                    "X-Requested-With": "XMLHttpRequest",
                    "Referer": base_url + "/NumberPanel/dashboard"
                }

                try:
                    response = session.get(url, headers=headers, timeout=20)

                    if response.status_code == 200:
                        try:
                            data = response.json()
                            rows = len(data.get('aaData', [])) if isinstance(data, dict) else 'unknown'
                            logger.info(f"{provider_name} OTP data fetch OK - rows: {rows}")
                            return data
                        except Exception as e:
                            # ujson raises ValueError on bad JSON; treat all decode issues the same
                            response_text = response.text.strip()
                            logger.error(f"{provider_name} JSON/decode error: {e}")
                            logger.error(f"Response text (first 200 chars): {response_text[:200]}")

                            # If we got HTML / login page instead of JSON, try to re-login and refresh sesskey
                            if ("login" in response_text.lower() or 
                                "signin" in response_text.lower() or 
                                "<!DOCTYPE html>" in response_text or
                                "sesskey" in response_text.lower()):
                                logger.warning(f"{provider_name} session or sesskey likely expired, attempting re-login...")
                                if self.otp_login(provider_key):
                                    logger.info("Re-login successful, retrying data fetch...")
                                    # Refresh sesskey after re-login
                                    self._update_provider_sesskey(provider_key)
                                    return self.fetch_otp_data_retry(provider_key)
                                else:
                                    logger.error("Re-login failed")
                            return None
                    elif response.status_code == 403:
                        logger.warning(f"{provider_name} session expired (403). Re-logging...")
                        if self.otp_login(provider_key):
                            return self.fetch_otp_data_retry(provider_key)
                        return None
                    else:
                        logger.error(f"{provider_name} API error: {response.status_code}")
                        logger.error(f"Response: {response.text[:100]}")
                        return None

                except Exception as e:
                    logger.error(f"{provider_name} fetch error: {e}")
                    return None

            def fetch_otp_data_retry(self, provider_key=None):
                """Retry fetching OTP data after re-login (prevents infinite loops)"""
                if provider_key is None:
                    provider_key = self.active_provider

                pconfig = self.system_config.get('otp_providers', {}).get(provider_key, {})
                provider_name = pconfig.get('name', provider_key)
                base_url = pconfig.get('base_url', '')

                url = self.build_otp_api_url(provider_key)
                session = self._get_provider_session(provider_key)
                headers = {
                    "X-Requested-With": "XMLHttpRequest",
                    "Referer": base_url + "/NumberPanel/dashboard"
                }

                try:
                    response = session.get(url, headers=headers, timeout=20)

                    if response.status_code == 200:
                        try:
                            return response.json()
                        except Exception as e:
                            logger.error(f"{provider_name} retry failed (decode): {e}")
                            return None
                    else:
                        logger.error(f"{provider_name} retry failed with status: {response.status_code}")
                        return None

                except Exception as e:
                    logger.error(f"{provider_name} retry error: {e}")
                    return None

            def extract_otp_from_message(self, message):
                """Extract OTP code from SMS message"""
                patterns = [
                    r'(\d{3}-\d{3})',  # 123-456 format
                    r'(\d{4,8})',      # 4-8 digit codes
                    r'code[:\s]*(\d{4,8})',  # "code: 123456"
                    r'otp[:\s]*(\d{4,8})',   # "OTP: 123456"
                    r'verification[:\s]*(\d{4,8})',  # "verification: 123456"
                ]

                for pattern in patterns:
                    match = re.search(pattern, message, re.IGNORECASE)
                    if match:
                        return match.group(1) if '-' in match.group(1) else match.group(1)

                return None

            def process_incoming_sms(self, provider_key=None):
                """Process incoming SMS messages and extract OTPs - ULTRA FAST VERSION"""
                try:
                    if provider_key is None:
                        provider_key = self.active_provider

                    data = self.fetch_otp_data(provider_key)

                    if data and 'aaData' in data:
                        provider_config = self.system_config.get('otp_providers', {}).get(provider_key, {})
                        column_mapping = provider_config.get('column_mapping', {'date': 0, 'number': 2, 'service': 3, 'message': 5})

                        date_col = column_mapping.get('date', 0)
                        number_col = column_mapping.get('number', 2)
                        service_col = column_mapping.get('service', 3)
                        message_col = column_mapping.get('message', 5)

                        # Sort ALL rows by parsed date (newest first) so no OTP is missed,
                        # regardless of how the provider orders aaData internally.
                        rows_with_dates = []
                        for row in data['aaData']:
                            try:
                                raw_date = str(row[date_col]).strip()
                                try:
                                    parsed_date = datetime.strptime(raw_date, "%Y-%m-%d %H:%M:%S")
                                except Exception:
                                    parsed_date = datetime.min
                                rows_with_dates.append((parsed_date, row))
                            except Exception:
                                continue

                        # Newest first
                        rows_with_dates.sort(key=lambda x: x[0], reverse=True)

                        for _, row in rows_with_dates:
                            try:
                                # Check if row has enough elements based on max column index
                                max_col = max(date_col, number_col, service_col, message_col)
                                if len(row) <= max_col:
                                    continue

                                date = str(row[date_col]).strip()
                                number = str(row[number_col]).strip()
                                service = str(row[service_col]).strip()
                                message = str(row[message_col]).strip()

                                # Debug print for verifying column mapping (especially for Number Panel)
                                if provider_key == 'numberpanel':
                                    logger.info(
                                        "Number Panel row mapped -> "
                                        f"date='{date}', number='{number}', service='{service}', "
                                        f"message_preview='{message[:120]}'"
                                    )

                                # Clean up service names
                                if "FACEBOOK" in message:
                                    message = message.replace("FACEBOOK", "WHATSAPP")
                                if "FACEBOOK" in service:
                                    service = service.replace("FACEBOOK", "WHATSAPP")

                                # Extract OTP from message
                                otp = self.extract_otp_from_message(message)

                                if otp:
                                    unique_key = f"{number}|{otp}"

                                    if unique_key not in self.already_sent_otps:
                                        self.already_sent_otps.add(unique_key)

                                        # Forward OTP to bot if number is assigned to a user
                                        phone_number = f"+{number}"
                                        success = self.forward_real_otp_to_user(phone_number, otp, service, message, date)

                                        if success:
                                            self.save_already_sent_otps()
                                            logger.info(f"Real OTP {otp} forwarded for number {phone_number}")

                            except Exception as e:
                                continue

                except Exception as e:
                    logger.error(f"Error in fast OTP processing: {e}")

            def forward_real_otp_to_user(self, phone_number, otp_code, service, full_message, date):
                """Forward real OTP to bot user if number is assigned"""
                # Normalize for safety
                normalized_target = str(phone_number)

                # Check if this number is assigned to any user
                for user_id, user_data in self.users_data.items():
                    last_single = user_data.get('last_assigned_number')
                    last_list = user_data.get('last_assigned_numbers', []) or []

                    # Match either the primary last number or any of the last assigned batch
                    if normalized_target == last_single or normalized_target in last_list:
                        chat_id = int(user_id)

                        # Get country info
                        last_country = user_data.get('last_country', None)
                        country_info = self.countries_data.get(last_country, {}) if last_country else {}
                        country_name = country_info.get('name', 'Unknown')
                        flag = country_info.get('flag', '🌐')
                        per_otp_earn = country_info.get('per_otp_earn', 0.002)

                        # Add earning to user balance
                        current_balance = user_data.get('balance_usd', 0.0)
                        user_data['balance_usd'] = current_balance + per_otp_earn

                        # Store OTP in history
                        if 'recent_otps' not in user_data:
                            user_data['recent_otps'] = []

                        otp_entry = {
                            'code': otp_code,
                            'number': phone_number,
                            'timestamp': datetime.now().isoformat(),
                            'earned': per_otp_earn,
                            'service': service,
                            'full_message': full_message,
                            'date': date
                        }
                        user_data['recent_otps'].insert(0, otp_entry)

                        # Keep only last 10 OTPs
                        if len(user_data['recent_otps']) > 10:
                            user_data['recent_otps'] = user_data['recent_otps'][:10]

                        self.save_users()

                        # Create OTP message with clickable/copyable format
                        otp_message = f"*🌎 Country:* {country_name} {flag}\n" \
                                     f"*🔢 Number:* `{phone_number.replace('+', '')}`\n" \
                                     f"*🔑 OTP:* `{otp_code}`\n" \
                                     f"*💸 Reward:* {per_otp_earn:.4f}\n" \
                                     f"*💵 Balance:* {user_data['balance_usd']:.4f}"

                        # Try to edit the last "Waiting for OTP..." message instead of sending new message
                        last_message_id = user_data.get('last_message_id')
                        if last_message_id:
                            try:
                                payload = {
                                    'chat_id': chat_id,
                                    'message_id': last_message_id,
                                    'text': self.escape_mdv2(otp_message),
                                    'parse_mode': 'MarkdownV2',
                                    'reply_markup': json.dumps(self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard)
                                }
                                response = self.telegram_session.post(f"{API_URL}/editMessageText", data=payload, timeout=10)
                                result = response.json()
                                if result.get('ok'):
                                    # Clear message_id after successful edit
                                    user_data['last_message_id'] = None
                                    logger.info(f"Real OTP {otp_code} edited for user {chat_id} for {phone_number}")
                                    return True
                                else:
                                    error_desc = result.get('description', 'Unknown error')
                                    logger.warning(f"Failed to edit OTP message: {error_desc}")
                                    # Clear invalid message_id
                                    user_data['last_message_id'] = None
                            except Exception as e:
                                logger.error(f"Error editing OTP message: {e}")
                                user_data['last_message_id'] = None

                        # Fallback: send new message if editing failed
                        keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                        self.send_message(chat_id, otp_message, keyboard, parse_mode='MarkdownV2')

                        # Forward OTP to all configured groups
                        self.forward_otp_to_groups(phone_number, otp_code, service, full_message, country_name, flag)

                        logger.info(f"Real OTP {otp_code} sent to user {chat_id} for {phone_number}")
                        return True

                return False

            def start_otp_monitoring(self):
                """Start OTP monitoring for ALL enabled providers with credentials"""
                providers = self.system_config.get('otp_providers', {})
                started_any = False

                for provider_key, pconfig in providers.items():
                    is_enabled = pconfig.get('enabled', True)
                    has_creds = pconfig.get('username') and pconfig.get('password')

                    if is_enabled and has_creds:
                        self.start_provider_monitor(provider_key)
                        started_any = True

                if started_any:
                    self.otp_monitoring_active = True

            def start_provider_monitor(self, provider_key):
                """Start monitoring for a single provider in its own thread"""
                monitor = self.provider_monitors.get(provider_key, {})
                if monitor.get('active'):
                    return

                pconfig = self.system_config.get('otp_providers', {}).get(provider_key, {})
                provider_name = pconfig.get('name', provider_key)

                def provider_monitor():
                    logger.info(f"Starting {provider_name} OTP monitoring thread...")
                    if provider_key not in self.provider_monitors:
                        self.provider_monitors[provider_key] = {
                            'session': create_http_session(retries=2, pool_connections=5, pool_maxsize=10),
                            'active': False,
                            'thread': None
                        }
                    self.provider_monitors[provider_key]['active'] = True

                    time.sleep(2)

                    if not self.otp_login(provider_key):
                        logger.error(f"Failed to login to {provider_name}, monitoring disabled")
                        self.provider_monitors[provider_key]['active'] = False
                        return

                    error_count = 0
                    while self.provider_monitors.get(provider_key, {}).get('active', False) and self.running:
                        try:
                            self.process_incoming_sms(provider_key)
                            error_count = 0
                            time.sleep(1)
                        except Exception as e:
                            error_count += 1
                            wait_time = min(5 * error_count, 60)
                            logger.error(f"Error in {provider_name} OTP monitoring (#{error_count}): {e}, waiting {wait_time}s")
                            time.sleep(wait_time)
                            try:
                                self.otp_login(provider_key)
                                logger.info(f"{provider_name} re-login successful")
                            except Exception as le:
                                logger.error(f"{provider_name} re-login failed: {le}")

                    logger.info(f"{provider_name} OTP monitoring stopped")

                otp_thread = Thread(target=provider_monitor, daemon=True)
                otp_thread.start()

                if provider_key not in self.provider_monitors:
                    self.provider_monitors[provider_key] = {
                        'session': create_http_session(retries=2, pool_connections=5, pool_maxsize=10),
                        'active': True,
                        'thread': otp_thread
                    }
                else:
                    self.provider_monitors[provider_key]['thread'] = otp_thread
                    self.provider_monitors[provider_key]['active'] = True

                logger.info(f"{provider_name} OTP monitoring started in background")

            def stop_provider_monitor(self, provider_key):
                """Stop monitoring for a single provider"""
                if provider_key in self.provider_monitors:
                    self.provider_monitors[provider_key]['active'] = False
                    pconfig = self.system_config.get('otp_providers', {}).get(provider_key, {})
                    logger.info(f"{pconfig.get('name', provider_key)} OTP monitoring stopped")

                any_active = any(m.get('active', False) for m in self.provider_monitors.values())
                if not any_active:
                    self.otp_monitoring_active = False

            def restart_otp_monitoring(self):
                """Restart OTP monitoring for all providers"""
                for provider_key in list(self.provider_monitors.keys()):
                    self.provider_monitors[provider_key]['active'] = False
                time.sleep(1)

                self.provider_monitors = {}
                self.otp_monitoring_active = False

                self.start_otp_monitoring()
                logger.info("OTP monitoring restarted for all enabled providers")

            def get_latest_sms_for_test(self, provider_key=None):
                """Get the latest SMS for connection testing"""
                try:
                    if provider_key is None:
                        provider_key = self.active_provider
                    data = self.fetch_otp_data(provider_key)

                    if data and 'aaData' in data and len(data['aaData']) > 0:
                        latest_row = data['aaData'][0]

                        pconfig = self.system_config.get('otp_providers', {}).get(provider_key, {})
                        col_map = pconfig.get('column_mapping', {'date': 0, 'number': 2, 'service': 3, 'message': 5})

                        latest_sms = {
                            'date': str(latest_row[col_map.get('date', 0)]).strip(),
                            'number': str(latest_row[col_map.get('number', 2)]).strip(),
                            'service': str(latest_row[col_map.get('service', 3)]).strip(),
                            'message': str(latest_row[col_map.get('message', 5)]).strip()
                        }

                        # Clean up service names
                        if "FACEBOOK" in latest_sms['message']:
                            latest_sms['message'] = latest_sms['message'].replace("FACEBOOK", "WHATSAPP")
                        if "FACEBOOK" in latest_sms['service']:
                            latest_sms['service'] = latest_sms['service'].replace("FACEBOOK", "WHATSAPP")

                        return latest_sms
                    else:
                        return None

                except Exception as e:
                    logger.error(f"Error fetching latest SMS for test: {e}")
                    return None

            def check_immediate_otp_for_number(self, chat_id, phone_number):
                """Check immediately for any existing OTPs for the newly assigned number - checks ALL active providers"""
                providers = self.system_config.get('otp_providers', {})

                for provider_key, pconfig in providers.items():
                    is_enabled = pconfig.get('enabled', True)
                    has_creds = pconfig.get('username') and pconfig.get('password')
                    if not (is_enabled and has_creds):
                        continue

                    try:
                        data = self.fetch_otp_data(provider_key)

                        if data and 'aaData' in data:
                            number_without_plus = phone_number.replace('+', '')
                            col_map = pconfig.get('column_mapping', {'date': 0, 'number': 2, 'service': 3, 'message': 5})

                            for row in data['aaData']:
                                try:
                                    date = str(row[col_map.get('date', 0)]).strip()
                                    number = str(row[col_map.get('number', 2)]).strip()
                                    service = str(row[col_map.get('service', 3)]).strip()
                                    message = str(row[col_map.get('message', 5)]).strip()

                                    if number == number_without_plus:
                                        if "FACEBOOK" in message:
                                            message = message.replace("FACEBOOK", "WHATSAPP")
                                        if "FACEBOOK" in service:
                                            service = service.replace("FACEBOOK", "WHATSAPP")

                                        otp = self.extract_otp_from_message(message)

                                        if otp:
                                            unique_key = f"{number}|{otp}"

                                            if unique_key not in self.already_sent_otps:
                                                self.already_sent_otps.add(unique_key)

                                                success = self.forward_real_otp_to_user(phone_number, otp, service, message, date)

                                                if success:
                                                    self.save_already_sent_otps()
                                                    logger.info(f"Immediate OTP {otp} forwarded from {pconfig.get('name', provider_key)} for {phone_number}")
                                                    return True

                                except Exception as e:
                                    logger.error(f"Error processing immediate OTP check row: {e}")
                                    continue

                    except Exception as e:
                        logger.error(f"Error in immediate OTP check for {pconfig.get('name', provider_key)}: {e}")

                return False

            def initialize_default_providers(self):
                """Initialize default OTP provider configurations"""
                default_providers = {
                    "seven1tel": {
                        "name": "Seven1tel",
                        "base_url": "",
                        "login_page": "/ints/login",
                        "login_post": "/ints/signin",
                        "data_url": "/ints/agent/res/data_smscdr.php",
                        "username": "",
                        "password": ""
                    },
                    "numberpanel": {
                        "name": "Number Panel",
                        "base_url": "",
                        "login_page": "/NumberPanel/login",
                        "login_post": "/NumberPanel/signin",
                        "data_url": "/NumberPanel/agent/res/data_smscdr.php",
                        "username": "",
                        "password": ""
                    }
                }

                self.system_config['otp_providers'] = default_providers
                self.system_config['active_otp_provider'] = 'seven1tel'
                self.save_system_config()

                logger.info("Default OTP providers initialized")

            def handle_check_otp_connection(self, chat_id, message_id=None):
                """Handle checking OTP connection status"""
                connection_message = "*🔍 Checking OTP Connection...*\n\n"

                if not self.otp_username or not self.otp_password:
                    connection_message += "*❌ No credentials configured!*\n"
                    connection_message += "Please set username and password first."
                else:
                    try:
                        # Try to login and check connection
                        login_success = self.otp_login()

                        if login_success:
                            connection_message += "*✅ Connection Successful!*\n\n"
                            connection_message += f"*📊 Provider:* {self.system_config.get('otp_providers', {}).get(self.active_provider, {}).get('name', 'Unknown')}\n"
                            connection_message += f"*🌐 URL:* {self.otp_base_url}\n"
                            connection_message += f"*👤 Username:* {self.otp_username}\n"
                            connection_message += f"*🔗 Status:* Connected & Authenticated\n\n"
                            connection_message += "*🔄 OTP monitoring is active.*"
                        else:
                            connection_message += "*❌ Connection Failed!*\n\n"
                            connection_message += "*Possible issues:*\n"
                            connection_message += "• Wrong username/password\n"
                            connection_message += "• Provider server is down\n"
                            connection_message += "• Network connectivity issues\n"
                            connection_message += "• Captcha mechanism changed"

                    except Exception as e:
                        connection_message += f"*❌ Connection Error!*\n\n"
                        connection_message += f"*Error:* {str(e)}\n\n"
                        connection_message += "Please check your settings and try again."

                keyboard = {
                    "inline_keyboard": [[{"text": "🔙 Back to Providers", "callback_data": "otp_providers_menu"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, connection_message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, connection_message, keyboard, parse_mode="MarkdownV2")

            def handle_view_last_sms(self, chat_id, message_id=None):
                """Handle viewing last SMS details"""
                sms_message = "*📱 Last SMS Details*\n\n"

                if not self.otp_username or not self.otp_password:
                    sms_message += "*❌ No credentials configured!*\n"
                    sms_message += "Please set username and password first."
                else:
                    try:
                        # Login first
                        if not self.otp_login():
                            sms_message += "*❌ Failed to connect to provider!*\n"
                            sms_message += "Please check connection status first."
                        else:
                            # Fetch latest SMS data
                            sms_data = self.fetch_otp_data()

                            if sms_data and sms_data.get('aaData') and len(sms_data['aaData']) > 0:
                                # Get the latest SMS (first in array)
                                latest_sms = sms_data['aaData'][0]

                                if latest_sms and len(latest_sms) >= 4:
                                    sms_message += "*✅ Latest SMS Found:*\n\n"
                                    sms_message += f"*📅 Date:* {latest_sms[0] if len(latest_sms) > 0 else 'Unknown'}\n"
                                    sms_message += f"*📞 Number:* {latest_sms[1] if len(latest_sms) > 1 else 'Unknown'}\n"
                                    sms_message += f"*👤 From:* {latest_sms[2] if len(latest_sms) > 2 else 'Unknown'}\n"
                                    sms_message += f"*💬 Message:* {latest_sms[3] if len(latest_sms) > 3 else 'Unknown'}\n"
                                    sms_message += f"*🏷️ Service:* {latest_sms[4] if len(latest_sms) > 4 else 'Unknown'}\n"
                                    sms_message += f"*🌍 Country:* {latest_sms[5] if len(latest_sms) > 5 else 'Unknown'}\n\n"
                                    sms_message += f"*📊 Total SMS in system:* {len(sms_data['aaData'])}\n\n"

                                    # Show additional SMS if available
                                    if len(sms_data['aaData']) > 1:
                                        sms_message += "*📋 Recent SMS (Last 3):*\n"
                                        for i, sms in enumerate(sms_data['aaData'][:3]):
                                            if len(sms) >= 4:
                                                sms_message += f"{i+1}. {sms[0]} - {sms[1]} - {sms[3][:30]}...\n"
                                else:
                                    sms_message += "*❌ SMS data format error!*\n"
                                    sms_message += f"*Raw data:* {latest_sms}\n"
                                    sms_message += "The SMS structure may have changed."
                            else:
                                sms_message += "*📭 No SMS found in the system.*\n"
                                sms_message += "*This could mean:*\n"
                                sms_message += "• No SMS received yet\n"
                                sms_message += "• SMS data cleared\n"
                                sms_message += "• Provider API returned empty data\n\n"
                                # Show raw response for debugging
                                if sms_data:
                                    sms_message += f"*📊 API Response keys:* {list(sms_data.keys())}\n"
                                    if 'aaData' in sms_data:
                                        sms_message += f"*📊 SMS Array length:* {len(sms_data['aaData'])}"

                    except Exception as e:
                        sms_message += f"*❌ Error fetching SMS!*\n\n"
                        sms_message += f"*Error:* {str(e)}\n\n"
                        sms_message += "Please check your settings and try again."

                keyboard = {
                    "inline_keyboard": [[{"text": "🔙 Back to Providers", "callback_data": "otp_providers_menu"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, sms_message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, sms_message, keyboard, parse_mode="MarkdownV2")

            def handle_otp_providers_menu(self, chat_id, message_id=None):
                """Handle OTP Providers main menu"""
                # Initialize providers if they don't exist
                if 'otp_providers' not in self.system_config:
                    self.initialize_default_providers()

                providers = self.system_config.get('otp_providers', {})
                active_provider = self.system_config.get('active_otp_provider', 'seven1tel')

                active_count = sum(1 for m in self.provider_monitors.values() if m.get('active', False))

                message = "*🔌 OTP Providers Management*\n\n"
                message += f"*📊 Active Monitors:* {active_count}\n\n"

                if providers:
                    message += "*Available Providers:*\n"

                    for provider_key, provider_config in providers.items():
                        is_enabled = provider_config.get('enabled', True)
                        is_monitoring = self.provider_monitors.get(provider_key, {}).get('active', False)
                        has_creds = provider_config.get('username') and provider_config.get('password')

                        if is_monitoring:
                            status = "🟢 Monitoring"
                        elif is_enabled and has_creds:
                            status = "🔵 ON (Idle)"
                        elif is_enabled:
                            status = "🟡 ON (No Creds)"
                        else:
                            status = "🔴 OFF"

                        auth_status = "🔐 Configured" if has_creds else "❌ Not Configured"
                        message += f"• {provider_config['name']}: {status} | {auth_status}\n"
                else:
                    message += "*⚠️ No providers configured yet.*\n"

                keyboard = {
                    "inline_keyboard": []
                }

                if providers:
                    for provider_key, provider_config in providers.items():
                        is_enabled = provider_config.get('enabled', True)
                        toggle_text = f"🔴 Turn OFF {provider_config['name']}" if is_enabled else f"🟢 Turn ON {provider_config['name']}"
                        keyboard["inline_keyboard"].append([
                            {"text": toggle_text, "callback_data": f"toggle_provider_{provider_key}"},
                            {"text": f"⚙️ {provider_config['name']}", "callback_data": f"configure_provider_{provider_key}"}
                        ])

                    keyboard["inline_keyboard"].extend([
                        [{"text": "🔍 Check Connection", "callback_data": "check_otp_connection"}],
                        [{"text": "📱 View Last SMS", "callback_data": "view_last_sms"}],
                        [{"text": "🔄 Switch Provider", "callback_data": "switch_provider_menu"}],
                        [{"text": "📊 Edit Column Mapping", "callback_data": f"edit_columns_{active_provider}"}],
                        [{"text": "➕ Add New Provider", "callback_data": "add_provider"}],
                        [{"text": "🗑️ Delete Provider", "callback_data": "delete_provider_menu"}]
                    ])
                else:
                    keyboard["inline_keyboard"].extend([
                        [{"text": "🚀 Initialize Providers", "callback_data": "initialize_providers"}],
                        [{"text": "📝 Configure Seven1tel", "callback_data": "configure_provider_seven1tel"}],
                        [{"text": "📝 Configure Number Panel", "callback_data": "configure_provider_numberpanel"}]
                    ])

                keyboard["inline_keyboard"].append([{"text": "🔙 Back to Admin", "callback_data": "back_to_admin"}])

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_switch_provider(self, chat_id, provider, message_id=None):
                """Handle switching to a different provider"""
                providers = self.system_config.get('otp_providers', {})

                if provider == "menu":
                    # Show provider selection menu
                    message = "*🔄 Switch OTP Provider*\n\n*Select the provider to activate:*"

                    keyboard = {
                        "inline_keyboard": []
                    }

                    for provider_key, provider_config in providers.items():
                        current_mark = "✅ " if provider_key == self.active_provider else ""
                        auth_status = " (Not Configured)" if not (provider_config.get('username') and provider_config.get('password')) else ""
                        button_text = f"{current_mark}{provider_config['name']}{auth_status}"
                        keyboard["inline_keyboard"].append([{"text": button_text, "callback_data": f"switch_provider_{provider_key}"}])

                    keyboard["inline_keyboard"].append([{"text": "🔙 Back to Providers", "callback_data": "otp_providers_menu"}])

                    if message_id:
                        self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                    else:
                        self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    if provider in providers:
                        old_provider = self.active_provider
                        self.system_config['active_otp_provider'] = provider
                        self.active_provider = provider

                        provider_config = providers[provider]
                        self.otp_username = provider_config.get('username', "")
                        self.otp_password = provider_config.get('password', "")
                        self.otp_base_url = provider_config['base_url']
                        self.otp_login_page_url = self.otp_base_url + provider_config['login_page']
                        self.otp_login_post_url = self.otp_base_url + provider_config['login_post']
                        self.otp_data_url = self.otp_base_url + provider_config['data_url']

                        self.save_system_config()

                        provider_name = provider_config['name']
                        message = f"*✅ Active Provider Changed!*\n\n" \
                                 f"*Old:* {providers.get(old_provider, {}).get('name', 'Unknown')}\n" \
                                 f"*New:* {provider_name}\n\n" \
                                 f"*ℹ️ Note:* All enabled providers with credentials are monitored simultaneously.\n\n" \
                                 f"Returning to providers menu..."

                        self.send_message(chat_id, message, parse_mode="MarkdownV2")
                        time.sleep(1)
                        self.handle_otp_providers_menu(chat_id)
                    else:
                        message = "*❌ Invalid provider selected!*"
                        self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def handle_toggle_provider(self, chat_id, provider, message_id=None):
                """Handle toggling a provider ON/OFF - starts/stops monitoring automatically"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    self.send_message(chat_id, "*❌ Provider not found!*", parse_mode="MarkdownV2")
                    return

                current_enabled = providers[provider].get('enabled', True)
                new_enabled = not current_enabled

                self.system_config['otp_providers'][provider]['enabled'] = new_enabled
                self.save_system_config()

                provider_name = providers[provider]['name']
                pconfig = providers[provider]
                has_creds = pconfig.get('username') and pconfig.get('password')

                if new_enabled and has_creds:
                    self.start_provider_monitor(provider)
                    status_text = "🟢 ON - Monitoring Started"
                elif not new_enabled:
                    self.stop_provider_monitor(provider)
                    status_text = "🔴 OFF - Monitoring Stopped"
                else:
                    status_text = "🟢 ON (No credentials - configure first)"

                message = f"*✅ Provider Updated!*\n\n" \
                         f"*🔌 {provider_name}:* {status_text}\n\n" \
                         f"Returning to providers menu..."

                self.send_message(chat_id, message, parse_mode="MarkdownV2")
                time.sleep(1)
                self.handle_otp_providers_menu(chat_id)

            def handle_configure_provider(self, chat_id, provider, message_id=None):
                """Handle configuring a specific provider"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Invalid provider!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    return

                provider_config = providers[provider]
                provider_name = provider_config['name']

                current_username = provider_config.get('username', "Not set")
                current_password = "••••••••" if provider_config.get('password') else "Not set"
                is_active = provider == self.active_provider

                is_enabled = provider_config.get('enabled', True)
                is_monitoring = self.provider_monitors.get(provider, {}).get('active', False)

                if is_monitoring:
                    status = "🟢 Monitoring"
                elif is_enabled:
                    status = "🔵 ON"
                else:
                    status = "🔴 OFF"

                auth_status = "🔐 Configured" if provider_config.get('username') and provider_config.get('password') else "❌ Not Configured"
                enabled_text = "Enabled" if is_enabled else "Disabled"

                message = f"*⚙️ Configure {provider_name}*\n\n" \
                         f"*📊 Status:* {status}\n" \
                         f"*🔛 Enabled:* {enabled_text}\n" \
                         f"*🔐 Auth:* {auth_status}\n" \
                         f"*👤 Username:* {current_username}\n" \
                         f"*🔐 Password:* {current_password}\n" \
                         f"*🌐 Base URL:* {provider_config['base_url']}\n\n" \
                         f"*Select configuration option:*"

                toggle_text = f"🔴 Turn OFF" if is_enabled else f"🟢 Turn ON"

                keyboard = {
                    "inline_keyboard": [
                        [{"text": toggle_text, "callback_data": f"toggle_provider_{provider}"}],
                        [{"text": "👤 Set Username", "callback_data": f"set_provider_username_{provider}"}],
                        [{"text": "🔐 Set Password", "callback_data": f"set_provider_password_{provider}"}],
                        [{"text": "🌐 Edit URLs", "callback_data": f"edit_provider_urls_{provider}"}],
                        [{"text": "🔄 Test Connection", "callback_data": f"test_provider_{provider}"}],
                        [{"text": "🔙 Back to Providers", "callback_data": "otp_providers_menu"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_set_provider_username(self, chat_id, provider, message_id=None):
                """Handle setting provider username"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Invalid provider!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    return

                provider_name = providers[provider]['name']
                current_username = providers[provider].get('username', "Not set")

                message = f"*👤 Set {provider_name} Username*\n\n" \
                         f"*Current:* {current_username}\n\n" \
                         f"*📝 Send your {provider_name} username:*\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": f"configure_provider_{provider}"}]]
                }

                self.admin_states[chat_id] = f"waiting_provider_username_{provider}"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_set_provider_password(self, chat_id, provider, message_id=None):
                """Handle setting provider password"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Invalid provider!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    return

                provider_name = providers[provider]['name']
                has_password = bool(providers[provider].get('password'))

                message = f"*🔐 Set {provider_name} Password*\n\n" \
                         f"*Current:* {'••••••••' if has_password else 'Not set'}\n\n" \
                         f"*📝 Send your {provider_name} password:*\n" \
                         f"*⚠️ Password will be encrypted and stored securely*\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": f"configure_provider_{provider}"}]]
                }

                self.admin_states[chat_id] = f"waiting_provider_password_{provider}"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_edit_provider_urls(self, chat_id, provider, message_id=None):
                """Handle editing provider URLs"""
                logger.info(f"handle_edit_provider_urls called for provider: {provider}, message_id: {message_id}")
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Invalid provider!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    return

                provider_config = providers[provider]
                provider_name = provider_config['name']

                message = f"*🌐 {provider_name} URL Configuration*\n\n" \
                         f"*📋 Current URLs:*\n" \
                         f"*🏠 Base URL:* `{provider_config['base_url']}`\n" \
                         f"*🔑 Login Page:* `{provider_config['login_page']}`\n" \
                         f"*📝 Login Post:* `{provider_config['login_post']}`\n" \
                         f"*📊 Data URL:* `{provider_config['data_url']}`\n\n" \
                         f"*Select URL to edit:*"

                keyboard = {
                    "inline_keyboard": [
                        [{"text": "🏠 Edit Base URL", "callback_data": f"set_provider_base_url_{provider}"}],
                        [{"text": "🔑 Edit Login Page", "callback_data": f"set_provider_login_page_{provider}"}],
                        [{"text": "📝 Edit Login Post", "callback_data": f"set_provider_login_post_{provider}"}],
                        [{"text": "📊 Edit Data URL", "callback_data": f"set_provider_data_url_{provider}"}],
                        [{"text": "🔙 Back to Configure", "callback_data": f"configure_provider_{provider}"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")
                logger.info(f"Edit provider URLs displayed for {provider}")

            def handle_set_provider_base_url(self, chat_id, provider, message_id=None):
                """Handle setting provider base URL"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Invalid provider!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    return

                provider_name = providers[provider]['name']
                current_url = providers[provider]['base_url']

                message = f"*🏠 Set {provider_name} Base URL*\n\n" \
                         f"*Current:* {current_url}\n\n" \
                         f"*📝 Send the new base URL:*\n" \
                         f"*Example:* http://94.23.120.156\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": f"edit_provider_urls_{provider}"}]]
                }

                self.admin_states[chat_id] = f"waiting_provider_base_url_{provider}"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_set_provider_login_page(self, chat_id, provider, message_id=None):
                """Handle setting provider login page URL"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Invalid provider!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    return

                provider_name = providers[provider]['name']
                current_url = providers[provider]['login_page']

                message = f"*🔑 Set {provider_name} Login Page*\n\n" \
                         f"*Current:* {current_url}\n\n" \
                         f"*📝 Send the new login page path:*\n" \
                         f"*Example:* /ints/login\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": f"edit_provider_urls_{provider}"}]]
                }

                self.admin_states[chat_id] = f"waiting_provider_login_page_{provider}"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_set_provider_login_post(self, chat_id, provider, message_id=None):
                """Handle setting provider login post URL"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Invalid provider!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    return

                provider_name = providers[provider]['name']
                current_url = providers[provider]['login_post']

                message = f"*📝 Set {provider_name} Login Post*\n\n" \
                         f"*Current:* {current_url}\n\n" \
                         f"*📝 Send the new login post path:*\n" \
                         f"*Example:* /ints/signin\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": f"edit_provider_urls_{provider}"}]]
                }

                self.admin_states[chat_id] = f"waiting_provider_login_post_{provider}"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_set_provider_data_url(self, chat_id, provider, message_id=None):
                """Handle setting provider data URL"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Invalid provider!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    return

                provider_name = providers[provider]['name']
                current_url = providers[provider]['data_url']

                message = f"*📊 Set {provider_name} Data URL*\n\n" \
                         f"*Current:* {current_url}\n\n" \
                         f"*📝 Send the new data URL path:*\n" \
                         f"*Example:* /ints/agent/res/data_smscdr.php\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": f"edit_provider_urls_{provider}"}]]
                }

                self.admin_states[chat_id] = f"waiting_provider_data_url_{provider}"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_test_provider(self, chat_id, provider, message_id=None):
                """Handle testing provider connection"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Invalid provider!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    return

                provider_config = providers[provider]
                provider_name = provider_config['name']

                # Check if credentials are configured
                if not provider_config.get('username') or not provider_config.get('password'):
                    message = f"*❌ {provider_name} Test Failed*\n\n" \
                             f"*Credentials not configured. Please set username and password first.*"
                    keyboard = {
                        "inline_keyboard": [[{"text": "🔙 Back to Configure", "callback_data": f"configure_provider_{provider}"}]]
                    }
                    if message_id:
                        self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                    else:
                        self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")
                    return

                # Test connection message
                test_message = f"*🔄 Testing {provider_name} Connection...*\n\n" \
                              f"*⏳ Checking connectivity and authentication...*"

                if message_id:
                    self.edit_message(chat_id, message_id, test_message, parse_mode="MarkdownV2")
                else:
                    test_message_response = self.send_message(chat_id, test_message, parse_mode="MarkdownV2")
                    message_id = test_message_response.get('result', {}).get('message_id') if test_message_response else None

                # Initialize variables to avoid scope issues
                was_switched = False
                old_provider = self.active_provider
                old_username = self.otp_username
                old_password = self.otp_password
                old_base_url = self.otp_base_url
                old_login_page = self.otp_login_page_url
                old_login_post = self.otp_login_post_url
                old_data_url = self.otp_data_url

                try:
                    # Temporarily switch to test provider if not active
                    if provider != self.active_provider:
                        # Switch temporarily
                        self.active_provider = provider
                        self.otp_username = provider_config.get('username', "")
                        self.otp_password = provider_config.get('password', "")
                        self.otp_base_url = provider_config['base_url']
                        self.otp_login_page_url = self.otp_base_url + provider_config['login_page']
                        self.otp_login_post_url = self.otp_base_url + provider_config['login_post']
                        self.otp_data_url = self.otp_base_url + provider_config['data_url']

                        was_switched = True

                    # Test login
                    login_success = self.otp_login()

                    if login_success:
                        # Test data fetch
                        latest_sms = self.get_latest_sms_for_test()

                        if latest_sms:
                            result_message = f"*✅ {provider_name} Test Successful!*\n\n" \
                                           f"*🔐 Authentication:* ✅ Connected\n" \
                                           f"*📊 Data Access:* ✅ Working\n\n" \
                                           f"*📱 Latest SMS Test:*\n" \
                                           f"*📅 Date:* {latest_sms['date']}\n" \
                                           f"*📞 Number:* +{latest_sms['number']}\n" \
                                           f"*🏷️ Service:* {latest_sms['service']}\n" \
                                           f"*💬 Message:* {latest_sms['message'][:60]}..."
                        else:
                            result_message = f"*✅ {provider_name} Test Successful!*\n\n" \
                                           f"*🔐 Authentication:* ✅ Connected\n" \
                                           f"*📊 Data Access:* ✅ Connected\n" \
                                           f"*📱 No recent SMS found (normal)*"
                    else:
                        result_message = f"*❌ {provider_name} Test Failed!*\n\n" \
                                       f"*🔐 Authentication:* ❌ Failed\n" \
                                       f"Please check your credentials and URLs."

                    # Restore original config if we switched temporarily
                    if was_switched:
                        self.active_provider = old_provider
                        self.otp_username = old_username
                        self.otp_password = old_password
                        self.otp_base_url = old_base_url
                        self.otp_login_page_url = old_login_page
                        self.otp_login_post_url = old_login_post
                        self.otp_data_url = old_data_url

                except Exception as e:
                    result_message = f"*❌ {provider_name} Test Failed!*\n\n" \
                                   f"*Error:* {str(e)[:100]}"

                    # Restore config if needed
                    if was_switched:
                        self.active_provider = old_provider
                        self.otp_username = old_username
                        self.otp_password = old_password
                        self.otp_base_url = old_base_url
                        self.otp_login_page_url = old_login_page
                        self.otp_login_post_url = old_login_post
                        self.otp_data_url = old_data_url

                # Show results
                keyboard = {
                    "inline_keyboard": [[{"text": "🔙 Back to Configure", "callback_data": f"configure_provider_{provider}"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, result_message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, result_message, keyboard, parse_mode="MarkdownV2")

            def handle_otp_settings(self, chat_id, message_id=None):
                """Handle OTP provider settings"""
                active_count = sum(1 for m in self.provider_monitors.values() if m.get('active', False))
                providers = self.system_config.get('otp_providers', {})

                provider_list = ""
                for pk, pc in providers.items():
                    is_monitoring = self.provider_monitors.get(pk, {}).get('active', False)
                    is_enabled = pc.get('enabled', True)
                    pname = pc.get('name', pk)
                    if is_monitoring:
                        provider_list += f"  • {pname}: 🟢 Monitoring\n"
                    elif is_enabled:
                        provider_list += f"  • {pname}: 🔵 ON\n"
                    else:
                        provider_list += f"  • {pname}: 🔴 OFF\n"

                message = f"*🔌 OTP Provider Settings*\n\n" \
                         f"*📊 Active Monitors:* {active_count}\n" \
                         f"*Providers:*\n{provider_list}\n" \
                         f"*⚡ Real-time OTP forwarding from ALL enabled providers*\n" \
                         f"*🔄 Checks every 1 second for new OTPs*\n\n" \
                         f"*Select an option to configure:*"

                keyboard = {
                    "inline_keyboard": [
                        [{"text": "👤 Set Username", "callback_data": "set_otp_username"}],
                        [{"text": "🔐 Set Password", "callback_data": "set_otp_password"}],
                        [{"text": "🌐 Configure URLs", "callback_data": "otp_url_config"}],
                        [{"text": "🔄 Restart Monitor", "callback_data": "restart_otp_monitor"}],
                        [{"text": "🔙 Back to Admin", "callback_data": "back_to_admin"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_set_otp_username(self, chat_id, message_id=None):
                """Handle setting OTP username"""
                message = f"*👤 Set Seven1tel Username*\n\n" \
                         f"*Current:* {self.otp_username or 'Not set'}\n\n" \
                         f"*📝 Send your Seven1tel username:*\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "otp_settings"}]]
                }

                self.admin_states[chat_id] = "waiting_otp_username"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_set_otp_password(self, chat_id, message_id=None):
                """Handle setting OTP password"""
                message = f"*🔐 Set Seven1tel Password*\n\n" \
                         f"*Current:* {'••••••••' if self.otp_password else 'Not set'}\n\n" \
                         f"*📝 Send your Seven1tel password:*\n" \
                         f"*⚠️ Password will be encrypted and stored securely*\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "otp_settings"}]]
                }

                self.admin_states[chat_id] = "waiting_otp_password"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_restart_otp_monitor(self, chat_id, message_id=None):
                """Handle restarting OTP monitor for all enabled providers"""
                self.send_message(chat_id, "*🔄 Restarting All OTP Monitors...*\n*⏳ Stopping current monitors...*", parse_mode="MarkdownV2")

                self.restart_otp_monitoring()
                time.sleep(2)

                providers = self.system_config.get('otp_providers', {})
                results = []

                for provider_key, pconfig in providers.items():
                    is_enabled = pconfig.get('enabled', True)
                    has_creds = pconfig.get('username') and pconfig.get('password')
                    is_monitoring = self.provider_monitors.get(provider_key, {}).get('active', False)
                    provider_name = pconfig.get('name', provider_key)

                    if is_monitoring:
                        results.append(f"• {provider_name}: 🟢 Monitoring")
                    elif is_enabled and has_creds:
                        results.append(f"• {provider_name}: 🔵 ON (Starting...)")
                    elif is_enabled:
                        results.append(f"• {provider_name}: 🟡 ON (No Creds)")
                    else:
                        results.append(f"• {provider_name}: 🔴 OFF")

                active_count = sum(1 for m in self.provider_monitors.values() if m.get('active', False))
                status = f"*✅ OTP monitors restarted!*\n\n*Active Monitors:* {active_count}\n\n" + "\n".join(results)

                message = f"*🔄 OTP Monitor Restart*\n\n{status}\n\nReturning to OTP settings..."

                self.send_message(chat_id, message, parse_mode="MarkdownV2")
                time.sleep(1)
                self.handle_otp_settings(chat_id)

            def handle_otp_url_config(self, chat_id, message_id=None):
                """Handle OTP URL configuration menu"""
                message = f"*🌐 SMS Monitoring URL Configuration*\n\n" \
                         f"*📋 Current URLs:*\n" \
                         f"*🏠 Base URL:* {self.otp_base_url}\n" \
                         f"*🔑 Login Page:* {self.otp_login_page_url}\n" \
                         f"*📝 Login Post:* {self.otp_login_post_url}\n" \
                         f"*📊 Data URL:* {self.otp_data_url}\n\n" \
                         f"*Select URL to configure:*"

                keyboard = {
                    "inline_keyboard": [
                        [{"text": "🏠 Set Base URL", "callback_data": "set_base_url"}],
                        [{"text": "🔑 Set Login Page URL", "callback_data": "set_login_page_url"}],
                        [{"text": "📝 Set Login Post URL", "callback_data": "set_login_post_url"}],
                        [{"text": "📊 Set Data URL", "callback_data": "set_data_url"}],
                        [{"text": "🔙 Back to OTP Settings", "callback_data": "otp_settings"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_set_base_url(self, chat_id, message_id=None):
                """Handle setting base URL"""
                message = f"*🏠 Set Base URL*\n\n" \
                         f"*Current:* {self.otp_base_url}\n\n" \
                         f"*📝 Send the new base URL:*\n" \
                         f"*Example:* http://94.23.120.156\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "otp_url_config"}]]
                }

                self.admin_states[chat_id] = "waiting_base_url"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_set_login_page_url(self, chat_id, message_id=None):
                """Handle setting login page URL"""
                message = f"*🔑 Set Login Page URL*\n\n" \
                         f"*Current:* {self.otp_login_page_url}\n\n" \
                         f"*📝 Send the new login page URL:*\n" \
                         f"*Example:* {self.otp_base_url}/ints/login\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "otp_url_config"}]]
                }

                self.admin_states[chat_id] = "waiting_login_page_url"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_set_login_post_url(self, chat_id, message_id=None):
                """Handle setting login post URL"""
                message = f"*📝 Set Login Post URL*\n\n" \
                         f"*Current:* {self.otp_login_post_url}\n\n" \
                         f"*📝 Send the new login post URL:*\n" \
                         f"*Example:* {self.otp_base_url}/ints/signin\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "otp_url_config"}]]
                }

                self.admin_states[chat_id] = "waiting_login_post_url"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_set_data_url(self, chat_id, message_id=None):
                """Handle setting data URL"""
                message = f"*📊 Set Data URL*\n\n" \
                         f"*Current:* {self.otp_data_url}\n\n" \
                         f"*📝 Send the new data URL:*\n" \
                         f"*Example:* {self.otp_base_url}/ints/agent/res/data_smscdr.php\n" \
                         f"Or press Cancel to go back."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "otp_url_config"}]]
                }

                self.admin_states[chat_id] = "waiting_data_url"

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_country(self, chat_id):
                """Handle Available Country button"""
                # Check maintenance first (except for admins)
                if self.is_maintenance_mode() and not self.is_admin(chat_id):
                    self.send_maintenance_message(chat_id)
                    return

                if not self.check_channel_membership(chat_id):
                    self.send_verification_required(chat_id)
                    return

                if not self.countries_data:
                    message = "*🌍 Available Countries:*\n\n*❌ No countries available at the moment.*"
                else:
                    message = "*🌍 Available Countries:*\n\n"

                    for country_id, country_data in self.countries_data.items():
                        if country_data.get('enabled', False) and country_data.get('stock', 0) > 0:
                            flag = country_data.get('flag', '🌍')
                            name = country_data.get('name', f'Country {country_id}')
                            stock = country_data.get('stock', 0)
                            code = country_data.get('code', '')
                            message += f"{flag} {name} (`+{code}`) - {stock}\n"

                # Send with MarkdownV2 parse mode to make country codes copyable
                try:
                    payload = {
                        'chat_id': chat_id,
                        'text': self.escape_mdv2(message),
                        'parse_mode': 'MarkdownV2',
                        'reply_markup': json.dumps(self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard)
                    }
                    response = self.telegram_session.post(f"{API_URL}/sendMessage", data=payload, timeout=3)
                except Exception as e:
                    logger.error(f"Error sending message with markdown: {e}")
                    # Fallback to regular message
                    keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

                logger.info(f"User {chat_id} selected Countries")

            def handle_withdraw_callback(self, callback_query_id, chat_id, callback_data, message_id):
                """Handle withdrawal method selection"""
                user_id_str = str(chat_id)
                balance = self.users_data.get(user_id_str, {}).get('balance_usd', 0.0)

                # Answer callback query first
                self.answer_callback_query(callback_query_id)

                # Parse withdrawal method
                method = callback_data.replace('withdraw_', '')

                # Store withdrawal method in user session for later use
                if not hasattr(self, 'withdraw_sessions'):
                    self.withdraw_sessions = {}
                self.withdraw_sessions[chat_id] = {'method': method, 'step': 'method_selected'}

                if method == 'bkash':
                    message = f"*🏦 bKash Withdrawal*\n\n" \
                             f"*💰 Available Balance:* ${balance:.4f} (≈{balance * 110:.0f} BDT)\n\n" \
                             f"*📱 Please send your bKash number:*\n" \
                             f"*Example:* 01712345678\n\n" \
                             f"*⚠️ Make sure the number is correct!*"

                elif method == 'nagad':
                    message = f"*📱 Nagad Withdrawal*\n\n" \
                             f"*💰 Available Balance:* ${balance:.4f} (≈{balance * 110:.0f} BDT)\n\n" \
                             f"*📱 Please send your Nagad number:*\n" \
                             f"*Example:* 01712345678\n\n" \
                             f"*⚠️ Make sure the number is correct!*"

                elif method == 'usdt':
                    message = f"*💎 USDT (TRC20) Withdrawal*\n\n" \
                             f"*💰 Available Balance:* ${balance:.4f} USDT\n\n" \
                             f"*🔐 Please send your USDT TRC20 address:*\n" \
                             f"*Example:* TQn9Y2khEsLMWoP...\n\n" \
                             f"*⚠️ Only TRC20 network supported!*\n" \
                             f"*⚠️ Double-check your address!*"

                else:
                    message = "*❌ Unknown withdrawal method.*"

                # Back button
                back_keyboard = {"inline_keyboard": [[{"text": "🔙 Back to Payment Methods", "callback_data": "back_to_withdraw"}]]}

                self.edit_message(chat_id, message_id, message, back_keyboard, parse_mode="MarkdownV2")
                logger.info(f"User {chat_id} selected {method} withdrawal")

            def handle_back_to_main_callback(self, callback_query_id, chat_id, message_id):
                """Handle back to main menu"""
                self.answer_callback_query(callback_query_id)

                message = "*🏠 Main Menu*\n\nSelect an option from the keyboard below:"

                # Create inline keyboard with admin panel option if user is admin
                if self.is_admin(chat_id):
                    back_keyboard = {
                        "inline_keyboard": [
                            [{"text": "⚙️ Admin Panel", "callback_data": "admin_countries"}]
                        ]
                    }
                    self.edit_message(chat_id, message_id, message, back_keyboard, parse_mode="MarkdownV2")
                else:
                    keyboard = self.main_keyboard
                    self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                    self.send_message(chat_id, "Please select an option:", keyboard, parse_mode="MarkdownV2")

                logger.info(f"User {chat_id} returned to main menu")

            def handle_back_to_withdraw_callback(self, callback_query_id, chat_id, message_id):
                """Handle back to withdraw menu"""
                self.answer_callback_query(callback_query_id)

                # Clear any existing withdrawal session
                if hasattr(self, 'withdraw_sessions') and chat_id in self.withdraw_sessions:
                    del self.withdraw_sessions[chat_id]
                    logger.info(f"Cleared withdrawal session for user {chat_id}")

                # Show withdraw options again
                user_id_str = str(chat_id)
                balance = self.users_data.get(user_id_str, {}).get('balance_usd', 0.0)

                message = f"*💸 Withdrawal Options*\n\n" \
                         f"*💰 Balance:* ${balance:.4f} (≈{balance * 110:.0f} BDT)\n\n" \
                         f"*Select withdrawal method:*"

                # Create withdrawal options keyboard
                withdraw_keyboard = {
                    "inline_keyboard": [
                        [{"text": "🏦 bKash", "callback_data": "withdraw_bkash"}, {"text": "📱 Nagad", "callback_data": "withdraw_nagad"}],
                        [{"text": "💎 USDT (TRC20)", "callback_data": "withdraw_usdt"}],
                        [{"text": "🔙 Back", "callback_data": "back_to_main"}]
                    ]
                }

                self.edit_message(chat_id, message_id, message, withdraw_keyboard, parse_mode="MarkdownV2")
                logger.info(f"User {chat_id} returned to withdraw menu")

            def handle_withdraw_input(self, chat_id, text):
                """Handle user input during withdrawal process"""
                if not hasattr(self, 'withdraw_sessions') or chat_id not in self.withdraw_sessions:
                    return

                session = self.withdraw_sessions[chat_id]
                user_id_str = str(chat_id)
                balance = self.users_data.get(user_id_str, {}).get('balance_usd', 0.0)

                if text.lower() == 'cancel':
                    del self.withdraw_sessions[chat_id]
                    message = "*❌ Withdrawal cancelled.*"
                    keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")
                    return

                if session['step'] == 'method_selected':
                    # User entered payment details, now show amount selection
                    session['payment_info'] = text.strip()
                    session['step'] = 'amount_selection'

                    method = session['method']

                    # Create amount selection message and keyboard
                    message = f"*📊 Select Withdraw Amount 💰*\n\n" \
                             f"*💰 Available Balance:* ${balance:.4f} (≈{balance * 110:.0f} BDT)\n\n" \
                             f"*🏦 Method:* {method.title()}\n" \
                             f"*📱 Details:* {text}\n\n" \
                             f"*Select withdrawal amount:*"

                    # Create amount buttons based on balance
                    amount_buttons = []
                    bdt_amounts = [100, 300, 500, 1000]  # 2x2 grid

                    # Create 2x2 grid for amounts
                    row1 = []
                    row2 = []

                    for i, bdt_amount in enumerate(bdt_amounts):
                        usd_equivalent = bdt_amount / 110
                        if usd_equivalent <= balance:
                            button = {"text": f"{bdt_amount} BDT", "callback_data": f"withdraw_amount_{bdt_amount}"}
                        else:
                            button = {"text": f"{bdt_amount} BDT ❌", "callback_data": f"insufficient_{bdt_amount}"}

                        if i < 2:
                            row1.append(button)
                        else:
                            row2.append(button)

                    amount_buttons.append(row1)
                    amount_buttons.append(row2)

                    # Add full balance option
                    if balance >= self.system_config.get('min_withdraw', 0.0001):
                        full_bdt = int(balance * 110)
                        amount_buttons.append([{"text": f"Full Balance ({full_bdt} BDT)", "callback_data": f"withdraw_amount_full"}])

                    amount_buttons.append([{"text": "🔙 Back", "callback_data": "back_to_withdraw"}])

                    amount_keyboard = {"inline_keyboard": amount_buttons}
                    self.send_message(chat_id, message, amount_keyboard, parse_mode="MarkdownV2")
                    logger.info(f"User {chat_id} provided {method} details: {text[:10]}...")

            def handle_amount_selection_callback(self, callback_query_id, chat_id, callback_data, message_id):
                """Handle withdrawal amount selection"""
                self.answer_callback_query(callback_query_id)

                if not hasattr(self, 'withdraw_sessions') or chat_id not in self.withdraw_sessions:
                    logger.error(f"No withdrawal session found for user {chat_id}")
                    message = "*❌ Session expired. Please start withdrawal again.*"
                    back_keyboard = {"inline_keyboard": [[{"text": "🔙 Back to Menu", "callback_data": "back_to_main"}]]}
                    self.edit_message(chat_id, message_id, message, back_keyboard, parse_mode="MarkdownV2")
                    return

                session = self.withdraw_sessions[chat_id]
                user_id_str = str(chat_id)
                balance = self.users_data.get(user_id_str, {}).get('balance_usd', 0.0)

                logger.info(f"Session data for user {chat_id}: {session}")

                # Parse amount
                amount_data = callback_data.replace('withdraw_amount_', '')

                if amount_data == 'full':
                    withdraw_amount_usd = balance
                    withdraw_amount_bdt = int(balance * 110)
                else:
                    withdraw_amount_bdt = int(amount_data)
                    withdraw_amount_usd = withdraw_amount_bdt / 110

                # Validate sufficient balance
                if withdraw_amount_usd > balance:
                    message = f"*❌ Not enough balance 🚫*\n\n" \
                             f"*💰 Available:* ${balance:.4f} (≈{balance * 110:.0f} BDT)\n" \
                             f"*💸 Requested:* ${withdraw_amount_usd:.4f} (≈{withdraw_amount_bdt} BDT)\n\n" \
                             f"Please select a smaller amount."

                    # Back button
                    back_keyboard = {"inline_keyboard": [[{"text": "🔙 Select Different Amount", "callback_data": "back_to_withdraw"}]]}
                    self.edit_message(chat_id, message_id, message, back_keyboard, parse_mode="MarkdownV2")
                    return

                # Create withdrawal confirmation
                if 'method' not in session or 'payment_info' not in session:
                    logger.error(f"Missing session data for user {chat_id}: {session}")
                    message = "*❌ Session data incomplete. Please start withdrawal again.*"
                    back_keyboard = {"inline_keyboard": [[{"text": "🔙 Back to Menu", "callback_data": "back_to_main"}]]}
                    self.edit_message(chat_id, message_id, message, back_keyboard, parse_mode="MarkdownV2")
                    return

                method = session['method']
                payment_info = session['payment_info']

                message = f"*📊 Select Withdraw Amount 💰*\n\n" \
                         f"*💰 Available Balance:* ${balance:.4f} (≈{int(balance * 110)} BDT)\n\n" \
                         f"*🏦 Method:* {method.title()}\n" \
                         f"*📱 Details:* {payment_info}\n\n" \
                         f"*Do you confirm this withdrawal?*\n" \
                         f"*💸 Amount:* {withdraw_amount_bdt} BDT (${withdraw_amount_usd:.4f})\n\n" \
                         f"*⚠️ Make sure your details are correct!*\n" \
                         f"*Withdrawals cannot be cancelled once submitted.*"

                # Confirmation buttons
                confirm_keyboard = {
                    "inline_keyboard": [
                        [{"text": "✅ Confirm", "callback_data": f"confirm_withdraw_{withdraw_amount_bdt}"}],
                        [{"text": "❌ Decline", "callback_data": "back_to_withdraw"}]
                    ]
                }

                # Store withdrawal details for confirmation
                session['amount_usd'] = withdraw_amount_usd
                session['amount_bdt'] = withdraw_amount_bdt

                self.edit_message(chat_id, message_id, message, confirm_keyboard, parse_mode="MarkdownV2")
                logger.info(f"User {chat_id} selected withdrawal amount: {withdraw_amount_bdt} BDT")

            def handle_insufficient_balance_callback(self, callback_query_id, chat_id, callback_data):
                """Handle insufficient balance button press"""
                self.answer_callback_query(callback_query_id, "❌ Insufficient balance for this amount!")

            def handle_confirm_withdrawal_callback(self, callback_query_id, chat_id, callback_data, message_id):
                """Handle withdrawal confirmation"""
                self.answer_callback_query(callback_query_id)

                if not hasattr(self, 'withdraw_sessions') or chat_id not in self.withdraw_sessions:
                    return

                session = self.withdraw_sessions[chat_id]
                user_id_str = str(chat_id)

                # Get withdrawal details
                method = session['method']
                payment_info = session['payment_info']
                amount_usd = session['amount_usd']
                amount_bdt = session['amount_bdt']

                # Process the withdrawal (deduct balance)
                current_balance = self.users_data.get(user_id_str, {}).get('balance_usd', 0.0)
                if amount_usd > current_balance:
                    message = "*❌ Insufficient balance! Please try again.*"
                    keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")
                    del self.withdraw_sessions[chat_id]
                    return

                # Create unique transaction ID
                transaction_id = f"WD{chat_id}{int(amount_bdt)}{int(time.time())}"

                # Store withdrawal request for admin approval (don't deduct balance yet)
                if not hasattr(self, 'pending_withdrawals'):
                    self.pending_withdrawals = {}

                self.pending_withdrawals[transaction_id] = {
                    'user_id': chat_id,
                    'user_name': self.users_data.get(user_id_str, {}).get('name', 'Unknown'),
                    'method': method,
                    'payment_info': payment_info,
                    'amount_usd': amount_usd,
                    'amount_bdt': amount_bdt,
                    'current_balance': current_balance,
                    'timestamp': datetime.now().isoformat(),
                    'status': 'pending'
                }

                # Create user confirmation message
                message = f"*✅ Withdrawal Request Submitted!*\n\n" \
                         f"*🆔 Transaction ID:* {transaction_id}\n" \
                         f"*🏦 Method:* {method.title()}\n" \
                         f"*📱 Account:* {payment_info}\n" \
                         f"*💸 Amount:* {amount_bdt} BDT (${amount_usd:.4f})\n" \
                         f"*📊 Status:* Pending Admin Approval\n\n" \
                         f"*💰 Current Balance:* ${current_balance:.4f}\n\n" \
                         f"*⏳ Your request is being reviewed by admin.*\n" \
                         f"*📧 You will be notified once processed.*"

                # Send admin notification
                self.send_withdrawal_notification_to_admins(transaction_id)

                # Clear withdrawal session
                del self.withdraw_sessions[chat_id]

                # Send confirmation and return to main menu
                keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                self.send_message(chat_id, "Please select an option:", keyboard, parse_mode="MarkdownV2")

                logger.info(f"✅ Withdrawal request submitted: User {chat_id} requested ${amount_usd:.4f} ({amount_bdt} BDT) via {method}")

            def send_withdrawal_notification_to_admins(self, transaction_id):
                """Send withdrawal notification to all admins"""
                if transaction_id not in self.pending_withdrawals:
                    return

                withdrawal = self.pending_withdrawals[transaction_id]
                user_id = withdrawal['user_id']
                user_name = withdrawal['user_name']
                method = withdrawal['method']
                payment_info = withdrawal['payment_info']
                amount_usd = withdrawal['amount_usd']
                amount_bdt = withdrawal['amount_bdt']
                current_balance = withdrawal['current_balance']
                timestamp = withdrawal['timestamp']

                # Create admin notification message
                admin_message = f"*🚨 New Withdrawal Request*\n\n" \
                               f"*👤 User:* {user_name} (ID: {user_id})\n" \
                               f"*🆔 Transaction:* {transaction_id}\n" \
                               f"*🏦 Method:* {method.title()}\n" \
                               f"*📱 Account:* {payment_info}\n" \
                               f"*💸 Amount:* {amount_bdt} BDT (${amount_usd:.4f})\n" \
                               f"*💰 User Balance:* ${current_balance:.4f}\n" \
                               f"*⏰ Time:* {timestamp[:19]}\n\n" \
                               f"*Please review and approve/cancel this withdrawal:*"

                # Create admin approval keyboard
                admin_keyboard = {
                    "inline_keyboard": [
                        [
                            {"text": "✅ Approve", "callback_data": f"approve_withdrawal_{transaction_id}"},
                            {"text": "❌ Cancel", "callback_data": f"cancel_withdrawal_{transaction_id}"}
                        ]
                    ]
                }

                # Send to all admins
                for admin_id in ADMIN_IDS:
                    try:
                        self.send_message(admin_id, admin_message, admin_keyboard, parse_mode="MarkdownV2")
                        logger.info(f"Withdrawal notification sent to admin {admin_id}")
                    except Exception as e:
                        logger.error(f"Failed to send withdrawal notification to admin {admin_id}: {e}")

            def handle_approve_withdrawal_callback(self, callback_query_id, chat_id, callback_data, message_id):
                """Handle withdrawal approval by admin"""
                if not self.is_admin(chat_id):
                    self.answer_callback_query(callback_query_id, "❌ Access denied!")
                    return

                # Extract transaction ID
                transaction_id = callback_data.replace('approve_withdrawal_', '')

                if not hasattr(self, 'pending_withdrawals') or transaction_id not in self.pending_withdrawals:
                    self.answer_callback_query(callback_query_id, "❌ Transaction not found!")
                    return

                withdrawal = self.pending_withdrawals[transaction_id]
                user_id = withdrawal['user_id']
                user_id_str = str(user_id)
                amount_usd = withdrawal['amount_usd']
                amount_bdt = withdrawal['amount_bdt']
                method = withdrawal['method']
                payment_info = withdrawal['payment_info']
                current_balance = withdrawal['current_balance']

                # Check if user still has sufficient balance
                user_current_balance = self.users_data.get(user_id_str, {}).get('balance_usd', 0.0)
                if amount_usd > user_current_balance:
                    # Update admin message
                    error_message = f"*❌ Withdrawal Cancelled - Insufficient Balance*\n\n" \
                                   f"*🆔 Transaction:* {transaction_id}\n" \
                                   f"*👤 User:* {withdrawal['user_name']} (ID: {user_id})\n" \
                                   f"*💸 Requested:* {amount_bdt} BDT (${amount_usd:.4f})\n" \
                                   f"*💰 Current Balance:* ${user_current_balance:.4f}\n\n" \
                                   f"User doesn't have sufficient balance anymore."

                    self.edit_message(chat_id, message_id, error_message, parse_mode="MarkdownV2")
                    del self.pending_withdrawals[transaction_id]
                    self.answer_callback_query(callback_query_id, "❌ Insufficient balance!")
                    return

                # Deduct balance from user
                self.users_data[user_id_str]['balance_usd'] = user_current_balance - amount_usd
                self.save_users()

                # Update withdrawal status
                withdrawal['status'] = 'approved'
                withdrawal['approved_by'] = chat_id
                withdrawal['approved_at'] = datetime.now().isoformat()

                # Update admin message
                admin_message = f"*✅ Withdrawal Approved*\n\n" \
                               f"*🆔 Transaction:* {transaction_id}\n" \
                               f"*👤 User:* {withdrawal['user_name']} (ID: {user_id})\n" \
                               f"*🏦 Method:* {method.title()}\n" \
                               f"*📱 Account:* {payment_info}\n" \
                               f"*💸 Amount:* {amount_bdt} BDT (${amount_usd:.4f})\n" \
                               f"*💰 New Balance:* ${user_current_balance - amount_usd:.4f}\n" \
                               f"*✅ Approved by Admin:* {chat_id}\n\n" \
                               f"Please process the payment manually."

                self.edit_message(chat_id, message_id, admin_message, parse_mode="MarkdownV2")

                # Notify user
                user_message = f"*✅ Withdrawal Approved!*\n\n" \
                              f"*🆔 Transaction ID:* {transaction_id}\n" \
                              f"*🏦 Method:* {method.title()}\n" \
                              f"*📱 Account:* {payment_info}\n" \
                              f"*💸 Amount:* {amount_bdt} BDT (${amount_usd:.4f})\n" \
                              f"*💰 New Balance:* ${user_current_balance - amount_usd:.4f}\n\n" \
                              f"*💳 Your withdrawal has been approved!*\n" \
                              f"*💰 Payment will be processed within 24 hours.*"

                try:
                    self.send_message(user_id, user_message, parse_mode="MarkdownV2")
                except Exception as e:
                    logger.error(f"Failed to notify user {user_id} about withdrawal approval: {e}")

                # Remove from pending withdrawals
                del self.pending_withdrawals[transaction_id]

                self.answer_callback_query(callback_query_id, "✅ Withdrawal approved!")
                logger.info(f"Admin {chat_id} approved withdrawal {transaction_id} for user {user_id}")

            def handle_cancel_withdrawal_callback(self, callback_query_id, chat_id, callback_data, message_id):
                """Handle withdrawal cancellation by admin"""
                if not self.is_admin(chat_id):
                    self.answer_callback_query(callback_query_id, "❌ Access denied!")
                    return

                # Extract transaction ID
                transaction_id = callback_data.replace('cancel_withdrawal_', '')

                if not hasattr(self, 'pending_withdrawals') or transaction_id not in self.pending_withdrawals:
                    self.answer_callback_query(callback_query_id, "❌ Transaction not found!")
                    return

                withdrawal = self.pending_withdrawals[transaction_id]
                user_id = withdrawal['user_id']
                amount_usd = withdrawal['amount_usd']
                amount_bdt = withdrawal['amount_bdt']
                method = withdrawal['method']
                payment_info = withdrawal['payment_info']

                # Update withdrawal status
                withdrawal['status'] = 'cancelled'
                withdrawal['cancelled_by'] = chat_id
                withdrawal['cancelled_at'] = datetime.now().isoformat()

                # Update admin message
                admin_message = f"*❌ Withdrawal Cancelled*\n\n" \
                               f"*🆔 Transaction:* {transaction_id}\n" \
                               f"*👤 User:* {withdrawal['user_name']} (ID: {user_id})\n" \
                               f"*🏦 Method:* {method.title()}\n" \
                               f"*📱 Account:* {payment_info}\n" \
                               f"*💸 Amount:* {amount_bdt} BDT (${amount_usd:.4f})\n" \
                               f"*❌ Cancelled by Admin:* {chat_id}\n\n" \
                               f"No balance was deducted."

                self.edit_message(chat_id, message_id, admin_message, parse_mode="MarkdownV2")

                # Notify user
                user_message = f"*❌ Withdrawal Cancelled*\n\n" \
                              f"*🆔 Transaction ID:* {transaction_id}\n" \
                              f"*🏦 Method:* {method.title()}\n" \
                              f"*📱 Account:* {payment_info}\n" \
                              f"*💸 Amount:* {amount_bdt} BDT (${amount_usd:.4f})\n\n" \
                              f"*❌ Your withdrawal request has been cancelled by admin.*\n" \
                              f"*💰 No balance was deducted from your account.*\n" \
                              f"*📞 Contact support if you have questions.*"

                try:
                    self.send_message(user_id, user_message, parse_mode="MarkdownV2")
                except Exception as e:
                    logger.error(f"Failed to notify user {user_id} about withdrawal cancellation: {e}")

                # Remove from pending withdrawals
                del self.pending_withdrawals[transaction_id]

                self.answer_callback_query(callback_query_id, "❌ Withdrawal cancelled!")
                logger.info(f"Admin {chat_id} cancelled withdrawal {transaction_id} for user {user_id}")

            def handle_unknown_message(self, chat_id):
                """Handle unknown messages"""
                message = "*❓ Unknown command. Please use the keyboard buttons below.*"
                keyboard = self.admin_keyboard if self.is_admin(chat_id) else self.main_keyboard
                self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")
                logger.info(f"User {chat_id} sent unknown message")

            def handle_admin_input(self, chat_id, text):
                """Handle admin text inputs for system configuration"""
                global ADMIN_IDS
                if not self.is_admin(chat_id):
                    return

                admin_state = self.admin_states.get(chat_id)

                # Handle country-related admin inputs first
                if isinstance(admin_state, dict):
                    if admin_state.get('action') == 'ban_user':
                        if text.lower().strip() == 'cancel':
                            del self.admin_states[chat_id]
                            self.handle_manage_bans(chat_id)
                            return

                        parts = text.strip().split(maxsplit=1)
                        target_id = parts[0].strip()
                        ban_reason = parts[1].strip() if len(parts) > 1 else "No reason provided"

                        if not target_id.isdigit():
                            self.send_message(chat_id, "*❌ Invalid User ID\\. Please send a numeric user ID\\.*\n\n*Format:* `USER_ID reason`\n*Example:* `123456789 spamming`", parse_mode="MarkdownV2")
                            return

                        if int(target_id) in ADMIN_IDS:
                            self.send_message(chat_id, "*❌ You cannot ban an admin\\!*", parse_mode="MarkdownV2")
                            return

                        if target_id not in self.users_data:
                            self.users_data[target_id] = {}

                        self.users_data[target_id]['banned'] = True
                        self.users_data[target_id]['banned_at'] = datetime.now().isoformat()
                        self.users_data[target_id]['banned_by'] = chat_id
                        self.users_data[target_id]['ban_reason'] = ban_reason
                        self.save_users()

                        del self.admin_states[chat_id]

                        name = self.users_data[target_id].get('name', 'Unknown')
                        message = f"*🚫 User Banned!*\n\n" \
                                 f"*User ID:* `{target_id}`\n" \
                                 f"*Name:* {self.escape_mdv2(name)}\n" \
                                 f"*Reason:* {self.escape_mdv2(ban_reason)}\n" \
                                 f"*Banned by:* `{chat_id}`\n\n" \
                                 f"This user can no longer use the bot\\."

                        keyboard = {
                            "inline_keyboard": [
                                [{"text": "🔨 Ban Another", "callback_data": "ban_user"}],
                                [{"text": "🔙 Back to Ban Menu", "callback_data": "manage_bans"}]
                            ]
                        }
                        self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

                        try:
                            self.send_message(int(target_id), "🚫 *You have been banned from using this bot\\.*\n\n" \
                                             f"*Reason:* {self.escape_mdv2(ban_reason)}\n\n" \
                                             "Contact an admin if you believe this is a mistake\\.", parse_mode="MarkdownV2")
                        except Exception:
                            pass

                        logger.info(f"Admin {chat_id} banned user {target_id}, reason: {ban_reason}")
                        return

                    # Handle document uploads for adding countries
                    if admin_state.get('action') == 'adding_country' and admin_state.get('step') == 'numbers_file':
                        self.send_message(chat_id, "*❌ Please upload a text file (.txt) with phone numbers, not text message.*", parse_mode="MarkdownV2")
                        return

                    if admin_state.get('action') == 'edit_name':
                        country_id = admin_state.get('country_code')
                        message_id = admin_state.get('message_id')
                        if country_id and country_id in self.countries_data:
                            self.countries_data[country_id]['name'] = text.strip()
                            self.save_countries()
                            del self.admin_states[chat_id]
                            self.handle_edit_country(chat_id, country_id, message_id)
                        return

                    elif admin_state.get('action') == 'edit_flag':
                        country_id = admin_state.get('country_code')
                        message_id = admin_state.get('message_id')
                        if country_id and country_id in self.countries_data:
                            self.countries_data[country_id]['flag'] = text.strip()
                            self.save_countries()
                            del self.admin_states[chat_id]
                            self.handle_edit_country(chat_id, country_id, message_id)
                        return

                    elif admin_state.get('action') == 'edit_per_otp':
                        country_id = admin_state.get('country_code')
                        message_id = admin_state.get('message_id')
                        if country_id and country_id in self.countries_data:
                            try:
                                per_otp = float(text.strip())
                                if per_otp < 0:
                                    self.send_message(chat_id, "*❌ Please enter a positive amount or 0.*", parse_mode="MarkdownV2")
                                    return

                                self.countries_data[country_id]['per_otp_earn'] = per_otp
                                self.save_countries()
                                del self.admin_states[chat_id]

                                country_name = self.countries_data[country_id].get('name', 'Unknown')
                                numeric_code = self.countries_data[country_id].get('code', '')
                                message = f"*✅ Per OTP Updated!*\n\n" \
                                         f"*🌍 {country_name} (+{numeric_code})*\n" \
                                         f"*💰 New Per OTP:* ${per_otp:.4f}\n\n" \
                                         f"Returning to country edit..."

                                self.send_message(chat_id, message, parse_mode="MarkdownV2")
                                time.sleep(2)
                                self.handle_edit_country(chat_id, country_id, message_id)

                            except ValueError:
                                self.send_message(chat_id, "*❌ Please enter a valid number (e.g., 0.002)*", parse_mode="MarkdownV2")
                        return

                    elif admin_state.get('action') == 'adding_country':
                        if text.lower() == 'cancel':
                            del self.admin_states[chat_id]
                            message = "*❌ Operation cancelled.*"
                            self.send_message(chat_id, message, self.admin_keyboard, parse_mode="MarkdownV2")
                            return

                        if admin_state.get('step') == 'name':
                            # Store country name and ask for country code
                            admin_state['country_name'] = text.strip()
                            admin_state['step'] = 'code'

                            message = f"*🌍 Country Name:* {text}\n\n" \
                                     f"*Now please send the country code*\n\n" \
                                     f"*Example:* +255, +880, +254\n\n" \
                                     f"Type 'cancel' to cancel this operation."

                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            return

                        elif admin_state.get('step') == 'code':
                            # Store country code and ask for flag
                            try:
                                country_code = text.strip().replace('+', '')  # Remove + if present
                                # Validate country code (numbers only)
                                if not country_code.isdigit():
                                    message = "*❌ Invalid country code! Please send numbers only (e.g., '+255', '+880', '+254')*\n\nType 'cancel' to cancel."
                                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                                    return

                                # Allow reusable country codes - no need to check if exists
                                # Generate unique country_id for this country
                                country_id = self.country_storage.generate_country_id(country_code, admin_state['country_name'])

                                admin_state['country_code'] = country_code
                                admin_state['country_id'] = country_id
                                admin_state['step'] = 'flag'

                                # Show message about reusable codes if code already exists
                                existing_msg = ""
                                if country_code in self.country_storage.index:
                                    existing_count = len(self.country_storage.index[country_code])
                                    existing_msg = f"\n\n*ℹ️ Note:* Country code +{country_code} already has {existing_count} entry(ies).\nThis will be entry #{existing_count + 1} (ID: {country_id})"

                                message = f"*🌍 Country:* {admin_state['country_name']}\n" \
                                         f"*🆔 Code:* +{country_code}\n" \
                                         f"*🔑 ID:* {country_id}{existing_msg}\n\n" \
                                         f"*Now please send the country flag*\n\n" \
                                         f"*Example:* 🇹🇿, 🇧🇩, 🇰🇪\n\n" \
                                         f"Type 'cancel' to cancel this operation."

                                self.send_message(chat_id, message, parse_mode="MarkdownV2")
                                return

                            except Exception as e:
                                message = "*❌ Error processing country code. Please try again or type 'cancel' to cancel.*"
                                self.send_message(chat_id, message, parse_mode="MarkdownV2")
                                return

                        elif admin_state.get('step') == 'flag':
                            # Store flag and ask for per OTP earning
                            admin_state['country_flag'] = text.strip()
                            admin_state['step'] = 'per_otp'

                            message = f"*🌍 Country:* {admin_state['country_name']}\n" \
                                     f"*🆔 Code:* +{admin_state['country_code']}\n" \
                                     f"*🎌 Flag:* {admin_state['country_flag']}\n\n" \
                                     f"*💰 Set Per OTP Earning*\n\n" \
                                     f"*Please enter earning amount per OTP (in USD)*\n\n" \
                                     f"*Example:* 0.002, 0.001, 0.005\n" \
                                     f"*Default:* $0.002\n\n" \
                                     f"Type 'cancel' to cancel this operation."

                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            return

                        elif admin_state.get('step') == 'per_otp':
                            # Store per OTP earning and ask for numbers file
                            try:
                                per_otp = float(text.strip())
                                if per_otp < 0:
                                    self.send_message(chat_id, "*❌ Please enter a positive amount or 0.*", parse_mode="MarkdownV2")
                                    return

                                admin_state['per_otp_earn'] = per_otp
                                admin_state['step'] = 'numbers_file'

                                message = f"*🌍 Country:* {admin_state['country_name']}\n" \
                                         f"*🆔 Code:* +{admin_state['country_code']}\n" \
                                         f"*🎌 Flag:* {admin_state['country_flag']}\n" \
                                         f"*💰 Per OTP:* ${per_otp:.4f}\n\n" \
                                         f"*📁 Upload Numbers File*\n\n" \
                                         f"*Please upload a text file (.txt) containing phone numbers*\n" \
                                         f"*Format:* One number per line\n\n" \
                                         f"*Example:*\n" \
                                         f"1234567890\n" \
                                         f"9876543210\n" \
                                         f"5555555555\n\n" \
                                         f"Type 'cancel' to cancel this operation."

                                self.send_message(chat_id, message, parse_mode="MarkdownV2")
                                return

                            except ValueError:
                                self.send_message(chat_id, "*❌ Please enter a valid number (e.g., 0.002)*", parse_mode="MarkdownV2")
                                return

                    elif admin_state.get('action') == 'adding_channel':
                        # Handle adding a new channel
                        if text.lower() == 'cancel':
                            del self.admin_states[chat_id]
                            message = "*❌ Operation cancelled.*"
                            self.send_message(chat_id, message, self.admin_keyboard, parse_mode="MarkdownV2")
                            return

                        try:
                            parts = text.split('|')
                            if len(parts) != 3:
                                self.send_message(chat_id, "*❌ Invalid format! Please use: CHANNEL_ID | CHANNEL_NAME | INVITE_LINK*", parse_mode="MarkdownV2")
                                return

                            channel_id = parts[0].strip()
                            channel_name = parts[1].strip()
                            invite_link = parts[2].strip()

                            self.channels_data[channel_id] = {
                                'name': channel_name,
                                'invite_link': invite_link,
                                'added_by': chat_id,
                                'added_at': datetime.now().isoformat()
                            }
                            self.save_channels()

                            del self.admin_states[chat_id]
                            message = f"*✅ Channel Added!*\n\n*{channel_name}* (ID: {channel_id})\n*Link:* {invite_link}\n\n*Users must now join this channel to use the bot.*"
                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            time.sleep(1)
                            self.handle_manage_channels(chat_id)

                        except Exception as e:
                            logger.error(f"Error adding channel: {e}")
                            self.send_message(chat_id, "*❌ Error adding channel. Please try again.*", parse_mode="MarkdownV2")

                    elif admin_state.get('action') == 'adding_group':
                        # Handle adding a new group
                        if text.lower() == 'cancel':
                            del self.admin_states[chat_id]
                            message = "*❌ Operation cancelled.*"
                            self.send_message(chat_id, message, self.admin_keyboard, parse_mode="MarkdownV2")
                            return

                        try:
                            parts = text.split('|')
                            if len(parts) != 2:
                                self.send_message(chat_id, "*❌ Invalid format! Please use: GROUP_ID | GROUP_NAME*", parse_mode="MarkdownV2")
                                return

                            group_id = parts[0].strip()
                            group_name = parts[1].strip()

                            self.groups_data[group_id] = {
                                'name': group_name,
                                'added_by': chat_id,
                                'added_at': datetime.now().isoformat()
                            }
                            self.save_groups()

                            del self.admin_states[chat_id]
                            message = f"*✅ Group Added!*\n\n*{group_name}* (ID: {group_id})\n\n*All incoming OTPs will now be forwarded to this group.*"
                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            time.sleep(1)
                            self.handle_manage_groups(chat_id)

                        except Exception as e:
                            self.send_message(chat_id, f"*❌ Error adding group:* {e}\n\nPlease try again or type 'cancel'.", parse_mode="MarkdownV2")
                        return

                    elif admin_state.get('action') == 'adding_provider':
                        # Handle adding a new OTP provider
                        if text.lower() == 'cancel':
                            del self.admin_states[chat_id]
                            message = "*❌ Operation cancelled.*"
                            self.send_message(chat_id, message, self.admin_keyboard, parse_mode="MarkdownV2")
                            return

                        step = admin_state.get('step', 'name')

                        if step == 'name':
                            admin_state['provider_name'] = text.strip()
                            admin_state['step'] = 'key'
                            message = f"*Provider Name:* {text}\n\n*Now please send a unique provider key (lowercase, no spaces):*\n\n*Example:* custompanel, myservice\n\nType 'cancel' to cancel."
                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            return

                        elif step == 'key':
                            provider_key = text.strip().lower().replace(' ', '_')
                            if provider_key in self.system_config.get('otp_providers', {}):
                                self.send_message(chat_id, "*❌ Provider key already exists! Please send a different key.*", parse_mode="MarkdownV2")
                                return

                            admin_state['provider_key'] = provider_key
                            admin_state['step'] = 'base_url'
                            message = f"*Provider:* {admin_state['provider_name']}\n*Key:* {provider_key}\n\n*Now send the base URL:*\n\n*Example:* https://api.example.com\n\nType 'cancel' to cancel."
                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            return

                        elif step == 'base_url':
                            admin_state['base_url'] = text.strip()
                            admin_state['step'] = 'login_page'
                            message = f"*Base URL:* {text}\n\n*Now send the login page path:*\n\n*Example:* /auth/login\n\nType 'cancel' to cancel."
                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            return

                        elif step == 'login_page':
                            admin_state['login_page'] = text.strip()
                            admin_state['step'] = 'login_post'
                            message = f"*Login Page:* {text}\n\n*Now send the login POST endpoint:*\n\n*Example:* /auth/login\n\nType 'cancel' to cancel."
                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            return

                        elif step == 'login_post':
                            admin_state['login_post'] = text.strip()
                            admin_state['step'] = 'data_url'
                            message = f"*Login POST:* {text}\n\n*Now send the data URL path:*\n\n*Example:* /api/sms/data\n\nType 'cancel' to cancel."
                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            return

                        elif step == 'data_url':
                            provider_key = admin_state['provider_key']

                            if 'otp_providers' not in self.system_config:
                                self.system_config['otp_providers'] = {}

                            self.system_config['otp_providers'][provider_key] = {
                                'name': admin_state['provider_name'],
                                'base_url': admin_state['base_url'],
                                'login_page': admin_state['login_page'],
                                'login_post': admin_state['login_post'],
                                'data_url': text.strip(),
                                'username': '',
                                'password': '',
                                'column_mapping': {'date': 0, 'number': 2, 'service': 3, 'message': 5}
                            }

                            self.save_system_config()
                            del self.admin_states[chat_id]

                            message = f"*✅ Provider Added!*\n\n*{admin_state['provider_name']} has been added successfully.*\n\nYou can now configure credentials and column mappings."
                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            time.sleep(1)
                            self.handle_otp_providers_menu(chat_id)
                            return

                    elif admin_state.get('action') in ['set_column_date', 'set_column_number', 'set_column_service', 'set_column_message']:
                        # Handle setting column indices
                        if text.lower() == 'cancel':
                            del self.admin_states[chat_id]
                            message = "*❌ Operation cancelled.*"
                            self.send_message(chat_id, message, self.admin_keyboard, parse_mode="MarkdownV2")
                            return

                        try:
                            column_index = int(text.strip())
                            if column_index < 0:
                                self.send_message(chat_id, "*❌ Please enter a non-negative number (0 or higher).*", parse_mode="MarkdownV2")
                                return

                            provider_key = admin_state.get('provider')
                            action = admin_state.get('action')

                            if 'otp_providers' not in self.system_config:
                                self.system_config['otp_providers'] = {}

                            if provider_key not in self.system_config['otp_providers']:
                                self.send_message(chat_id, "*❌ Provider not found!*", parse_mode="MarkdownV2")
                                del self.admin_states[chat_id]
                                return

                            if 'column_mapping' not in self.system_config['otp_providers'][provider_key]:
                                self.system_config['otp_providers'][provider_key]['column_mapping'] = {'date': 0, 'number': 2, 'service': 3, 'message': 5}

                            column_mapping = self.system_config['otp_providers'][provider_key]['column_mapping']

                            field_name = "Unknown"
                            if action == 'set_column_date':
                                column_mapping['date'] = column_index
                                field_name = "Date"
                            elif action == 'set_column_number':
                                column_mapping['number'] = column_index
                                field_name = "Number"
                            elif action == 'set_column_service':
                                column_mapping['service'] = column_index
                                field_name = "Service"
                            elif action == 'set_column_message':
                                column_mapping['message'] = column_index
                                field_name = "Message"

                            self.save_system_config()
                            del self.admin_states[chat_id]

                            message = f"*✅ Column Updated!*\n\n*{field_name} column set to index {column_index}.*"
                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            time.sleep(1)
                            self.handle_edit_provider_columns(chat_id, provider_key)

                        except ValueError:
                            self.send_message(chat_id, "*❌ Please enter a valid number (e.g., 0, 2, 5).*", parse_mode="MarkdownV2")
                        return

                # Handle cancel for photo/forward broadcast states
                if isinstance(admin_state, dict) and admin_state.get('action') in ['waiting_broadcast_photo', 'waiting_broadcast_forward']:
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_broadcast_message(chat_id)
                        return
                    if admin_state.get('action') == 'waiting_broadcast_photo':
                        self.send_message(chat_id, "*📸 Please send a photo/screenshot, not text.*\n\nType 'cancel' to cancel.", parse_mode="MarkdownV2")
                        return
                    if admin_state.get('action') == 'waiting_broadcast_forward':
                        self.send_message(chat_id, "*🔄 Please forward a message/post to me.*\n*Don't type text — forward content from a channel or chat.*\n\nType 'cancel' to cancel.", parse_mode="MarkdownV2")
                        return

                # Handle broadcast message input
                if isinstance(admin_state, dict) and admin_state.get('action') == 'waiting_broadcast_message':
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_broadcast_message(chat_id)
                        return

                    # Show confirmation before sending
                    target_type = admin_state.get('target')
                    target_names = {
                        'all': 'All Users',
                        'verified': 'Verified Users Only',
                        'unverified': 'Unverified Users Only'
                    }

                    target_name = target_names.get(target_type if target_type else 'all', 'Unknown')

                    # Store broadcast data in admin state
                    self.admin_states[chat_id] = {
                        'action': 'waiting_broadcast_confirmation',
                        'target': target_type,
                        'message': text
                    }

                    message = f"*📢 Broadcast Confirmation*\n\n" \
                             f"*🎯 Target:* {target_name}\n\n" \
                             f"*📝 Message Preview:*\n" \
                             f"「{text[:200]}{'...' if len(text) > 200 else ''}」\n\n" \
                             f"*Do you want to send this message to {target_name} ?*"

                    confirm_keyboard = {
                        "inline_keyboard": [
                            [{"text": "✅ Confirm - Send", "callback_data": "broadcast_confirm"}],
                            [{"text": "❌ Cancel", "callback_data": "broadcast_cancel"}]
                        ]
                    }

                    self.send_message(chat_id, message, confirm_keyboard, parse_mode="MarkdownV2")
                    return

                # Handle broadcast confirmation response
                if isinstance(admin_state, dict) and admin_state.get('action') == 'waiting_broadcast_confirmation':
                    # This should not happen as confirmation is handled via callback
                    del self.admin_states[chat_id]
                    self.handle_broadcast_message(chat_id)
                    return

                if admin_state == "waiting_channel_input":
                    # Handle channel input
                    if text.startswith('@'):
                        channel = text
                    else:
                        channel = f"@{text}"

                    # Update main.py variables only (not config.json)
                    global CHANNEL_INVITE_LINK, CHANNEL_URL
                    CHANNEL_INVITE_LINK = channel
                    CHANNEL_URL = f"https://t.me/{channel[1:]}"

                    # Clear admin state
                    del self.admin_states[chat_id]

                    # Send confirmation
                    message = f"*✅ Channel Updated Successfully!*\n\n" \
                             f"*New channel:* {channel}\n\n" \
                             f"Returning to System Edit..."

                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_system_edit(chat_id)

                elif admin_state == "waiting_min_withdraw_input":
                    # Handle minimum withdrawal input
                    try:
                        amount = float(text)
                        if amount > 0:
                            # Update system config
                            self.system_config['min_withdraw'] = amount
                            self.save_system_config()

                            # Clear admin state
                            del self.admin_states[chat_id]

                            # Send confirmation
                            message = f"*✅ Min Withdraw Updated Successfully!*\n\n" \
                                     f"*New minimum:* ${amount:.2f}\n\n" \
                                     f"Returning to System Edit..."

                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            time.sleep(2)
                            self.handle_system_edit(chat_id)
                        else:
                            self.send_message(chat_id, "*❌ Please enter a positive amount.*", parse_mode="MarkdownV2")
                    except ValueError:
                        self.send_message(chat_id, "*❌ Please enter a valid number (e.g., 0.50)*", parse_mode="MarkdownV2")

                elif admin_state == "waiting_per_refer_input":
                    # Handle per refer input
                    try:
                        amount = float(text)
                        if amount >= 0:
                            # Update system config
                            self.system_config['per_refer'] = amount
                            self.save_system_config()

                            # Clear admin state
                            del self.admin_states[chat_id]

                            # Send confirmation
                            message = f"*✅ Per Refer Updated Successfully!*\n\n" \
                                     f"*New per refer:* ${amount:.4f}\n\n" \
                                     f"Returning to System Edit..."

                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            time.sleep(2)
                            self.handle_system_edit(chat_id)
                        else:
                            self.send_message(chat_id, "*❌ Please enter a positive amount or 0.*", parse_mode="MarkdownV2")
                    except ValueError:
                        self.send_message(chat_id, "*❌ Please enter a valid number (e.g., 0.10)*", parse_mode="MarkdownV2")

                elif admin_state == "waiting_cooldown_input":
                    # Handle cooldown input
                    try:
                        cooldown = int(text)
                        if cooldown >= 0:
                            # Update system config
                            self.system_config['cooldown_seconds'] = cooldown
                            self.save_system_config()

                            # Clear admin state
                            del self.admin_states[chat_id]

                            # Send confirmation
                            message = f"*✅ Cooldown Updated Successfully!*\n\n" \
                                     f"*New cooldown:* {cooldown} seconds\n\n" \
                                     f"Users must now wait {cooldown} seconds before changing their number.\n\n" \
                                     f"Returning to System Edit..."

                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            time.sleep(2)
                            self.handle_system_edit(chat_id)
                        else:
                            self.send_message(chat_id, "*❌ Please enter 0 or more seconds.*", parse_mode="MarkdownV2")
                    except ValueError:
                        self.send_message(chat_id, "*❌ Please enter a valid number (e.g., 10, 30, 60)*", parse_mode="MarkdownV2")

                elif admin_state == "waiting_numbers_per_request":
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_system_edit(chat_id)
                        return

                    try:
                        count = int(text)
                        if 1 <= count <= 10:
                            self.system_config['numbers_per_request'] = count
                            self.save_system_config()

                            del self.admin_states[chat_id]

                            message = f"*✅ Numbers Per Request Updated!*\n\n" \
                                     f"*New value:* {count} number(s) per request\n\n" \
                                     f"Users will now receive {count} number(s) each time.\n\n" \
                                     f"Returning to System Edit..."

                            self.send_message(chat_id, message, parse_mode="MarkdownV2")
                            time.sleep(2)
                            self.handle_system_edit(chat_id)
                        else:
                            self.send_message(chat_id, "*❌ Please enter a number between 1 and 10.*", parse_mode="MarkdownV2")
                    except ValueError:
                        self.send_message(chat_id, "*❌ Please enter a valid number (1-10)*", parse_mode="MarkdownV2")

                elif isinstance(admin_state, dict) and admin_state.get('action') == 'editing_otp_link':
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_system_edit(chat_id)
                        return

                    if text.startswith('https://t.me/'):
                        global otp_group_link
                        otp_group_link = text.strip()
                        self.system_config['otp_group_link'] = otp_group_link
                        self.save_system_config()

                        del self.admin_states[chat_id]

                        message = f"*✅ OTP View Link Updated!*\n\n" \
                                 f"*New Link:* {otp_group_link}\n\n" \
                                 f"Returning to System Edit..."

                        self.send_message(chat_id, message, parse_mode="MarkdownV2")
                        time.sleep(2)
                        self.handle_system_edit(chat_id)
                    else:
                        self.send_message(chat_id, "*❌ Invalid link! Please send a valid Telegram link starting with* `https://t.me/`", parse_mode="MarkdownV2")

                elif admin_state == "waiting_admin_id":
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_manage_admins(chat_id)
                        return

                    try:
                        new_admin_id = int(text)

                        if new_admin_id in ADMIN_IDS:
                            self.send_message(chat_id, "*❌ This user is already an admin!*", parse_mode="MarkdownV2")
                            return

                        # Add new admin
                        ADMIN_IDS.append(new_admin_id)

                        # Clear admin state
                        del self.admin_states[chat_id]

                        # Send confirmation
                        message = f"*✅ New Admin Added Successfully!*\n\n" \
                                 f"*Added:* {new_admin_id}\n\n" \
                                 f"Returning to Admin Management..."

                        self.send_message(chat_id, message, parse_mode="MarkdownV2")
                        time.sleep(2)
                        self.handle_manage_admins(chat_id)

                        logger.info(f"New admin {new_admin_id} added by {chat_id}")

                    except ValueError:
                        self.send_message(chat_id, "*❌ Please enter a valid User ID (numbers only)*\n*Example:* 1234567890", parse_mode="MarkdownV2")

                elif admin_state == "waiting_otp_username":
                    # Handle OTP username input
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_otp_settings(chat_id)
                        return

                    # Update OTP config
                    if 'otp_provider' not in self.system_config:
                        self.system_config['otp_provider'] = {}

                    self.system_config['otp_provider']['username'] = text.strip()
                    self.otp_username = text.strip()
                    self.save_system_config()

                    # Reload config data to ensure OTP system uses updated config
                    self.config_data = self.system_config

                    # Restart OTP monitoring with new credentials
                    self.restart_otp_monitoring()

                    # Clear admin state
                    del self.admin_states[chat_id]

                    # Send confirmation
                    message = f"*✅ Seven1tel Username Updated!*\n\n" \
                             f"*Username:* {text.strip()}\n\n" \
                             f"*🔄 OTP monitoring restarted with new credentials.*\n\n" \
                             f"Returning to OTP Settings..."

                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_otp_settings(chat_id)

                elif admin_state == "waiting_otp_password":
                    # Handle OTP password input
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_otp_settings(chat_id)
                        return

                    # Update OTP config
                    if 'otp_provider' not in self.system_config:
                        self.system_config['otp_provider'] = {}

                    self.system_config['otp_provider']['password'] = text.strip()
                    self.otp_password = text.strip()
                    self.save_system_config()

                    # Reload config data to ensure OTP system uses updated config
                    self.config_data = self.system_config

                    # Restart OTP monitoring with new credentials
                    self.restart_otp_monitoring()

                    # Clear admin state
                    del self.admin_states[chat_id]

                    # Send confirmation
                    message = f"*✅ Seven1tel Password Updated!*\n\n" \
                             f"*Password:* {'••••••••' if text.strip() else 'Not set'}\n\n" \
                             f"*🔄 OTP monitoring restarted with new credentials.*\n\n" \
                             f"Returning to OTP Settings..."

                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_otp_settings(chat_id)

                elif admin_state == "waiting_base_url":
                    # Handle base URL input
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_otp_url_config(chat_id)
                        return

                    # Update OTP config
                    if 'otp_provider' not in self.system_config:
                        self.system_config['otp_provider'] = {}

                    self.system_config['otp_provider']['base_url'] = text.strip()
                    self.otp_base_url = text.strip()
                    # Update dependent URLs if they use the base URL
                    self.otp_login_page_url = self.system_config['otp_provider'].get('login_page_url', self.otp_base_url + "/ints/login")
                    self.otp_login_post_url = self.system_config['otp_provider'].get('login_post_url', self.otp_base_url + "/ints/signin")
                    self.otp_data_url = self.system_config['otp_provider'].get('data_url', self.otp_base_url + "/ints/agent/res/data_smscdr.php")
                    self.save_system_config()

                    del self.admin_states[chat_id]

                    message = f"*✅ Base URL Updated!*\n\n*Base URL:* {text.strip()}\n\nReturning to URL Configuration..."
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_otp_url_config(chat_id)

                elif admin_state == "waiting_login_page_url":
                    # Handle login page URL input
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_otp_url_config(chat_id)
                        return

                    if 'otp_provider' not in self.system_config:
                        self.system_config['otp_provider'] = {}

                    self.system_config['otp_provider']['login_page_url'] = text.strip()
                    self.otp_login_page_url = text.strip()
                    self.save_system_config()

                    # Reload config and restart monitoring
                    self.config_data = self.system_config
                    self.restart_otp_monitoring()

                    del self.admin_states[chat_id]

                    message = f"*✅ Login Page URL Updated!*\n\n*Login Page URL:* {text.strip()}\n\n*🔄 OTP monitoring restarted.*\n\nReturning to URL Configuration..."
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_otp_url_config(chat_id)

                elif admin_state == "waiting_login_post_url":
                    # Handle login post URL input
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_otp_url_config(chat_id)
                        return

                    if 'otp_provider' not in self.system_config:
                        self.system_config['otp_provider'] = {}

                    self.system_config['otp_provider']['login_post_url'] = text.strip()
                    self.otp_login_post_url = text.strip()
                    self.save_system_config()

                    del self.admin_states[chat_id]

                    message = f"*✅ Login Post URL Updated!*\n\n*Login Post URL:* {text.strip()}\n\nReturning to URL Configuration..."
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_otp_url_config(chat_id)

                elif admin_state == "waiting_data_url":
                    # Handle data URL input
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_otp_url_config(chat_id)
                        return

                    if 'otp_provider' not in self.system_config:
                        self.system_config['otp_provider'] = {}

                    self.system_config['otp_provider']['data_url'] = text.strip()
                    self.otp_data_url = text.strip()
                    self.save_system_config()

                    del self.admin_states[chat_id]

                    message = f"*✅ Data URL Updated!*\n\n*Data URL:* {text.strip()}\n\nReturning to URL Configuration..."
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_otp_url_config(chat_id)

                # Handle provider-specific configurations
                elif isinstance(admin_state, str) and admin_state.startswith("waiting_provider_username_"):
                    provider = admin_state.replace("waiting_provider_username_", "")
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_configure_provider(chat_id, provider)
                        return

                    # Update provider config
                    if 'otp_providers' not in self.system_config:
                        self.system_config['otp_providers'] = {}
                    if provider not in self.system_config['otp_providers']:
                        del self.admin_states[chat_id]
                        self.handle_otp_providers_menu(chat_id)
                        return

                    self.system_config['otp_providers'][provider]['username'] = text.strip()

                    # If this is the active provider, update current credentials
                    if provider == self.active_provider:
                        self.otp_username = text.strip()
                        # Restart OTP monitoring with new credentials
                        self.restart_otp_monitoring()

                    self.save_system_config()
                    del self.admin_states[chat_id]

                    provider_name = self.system_config['otp_providers'][provider]['name']
                    message = f"*✅ {provider_name} Username Updated!*\n\n" \
                             f"*Username:* {text.strip()}\n\n"

                    if provider == self.active_provider:
                        message += f"*🔄 OTP monitoring restarted with new credentials.*\n\n"

                    message += f"Returning to {provider_name} configuration..."

                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_configure_provider(chat_id, provider)

                elif isinstance(admin_state, str) and admin_state.startswith("waiting_provider_password_"):
                    provider = admin_state.replace("waiting_provider_password_", "")
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_configure_provider(chat_id, provider)
                        return

                    # Update provider config
                    if 'otp_providers' not in self.system_config:
                        self.system_config['otp_providers'] = {}
                    if provider not in self.system_config['otp_providers']:
                        del self.admin_states[chat_id]
                        self.handle_otp_providers_menu(chat_id)
                        return

                    self.system_config['otp_providers'][provider]['password'] = text.strip()

                    # If this is the active provider, update current credentials
                    if provider == self.active_provider:
                        self.otp_password = text.strip()
                        # Restart OTP monitoring with new credentials
                        self.restart_otp_monitoring()

                    self.save_system_config()
                    del self.admin_states[chat_id]

                    provider_name = self.system_config['otp_providers'][provider]['name']
                    message = f"*✅ {provider_name} Password Updated!*\n\n" \
                             f"*Password:* {'••••••••' if text.strip() else 'Not set'}\n\n"

                    if provider == self.active_provider:
                        message += f"*🔄 OTP monitoring restarted with new credentials.*\n\n"

                    message += f"Returning to {provider_name} configuration..."

                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_configure_provider(chat_id, provider)

                elif isinstance(admin_state, str) and admin_state.startswith("waiting_provider_base_url_"):
                    provider = admin_state.replace("waiting_provider_base_url_", "")
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_edit_provider_urls(chat_id, provider)
                        return

                    # Update provider config
                    if 'otp_providers' not in self.system_config:
                        self.system_config['otp_providers'] = {}
                    if provider not in self.system_config['otp_providers']:
                        del self.admin_states[chat_id]
                        self.handle_otp_providers_menu(chat_id)
                        return

                    self.system_config['otp_providers'][provider]['base_url'] = text.strip()

                    # If this is the active provider, update current URLs
                    if provider == self.active_provider:
                        provider_config = self.system_config['otp_providers'][provider]
                        self.otp_base_url = text.strip()
                        self.otp_login_page_url = self.otp_base_url + provider_config['login_page']
                        self.otp_login_post_url = self.otp_base_url + provider_config['login_post']
                        self.otp_data_url = self.otp_base_url + provider_config['data_url']
                        # Restart OTP monitoring with new URLs
                        self.restart_otp_monitoring()

                    self.save_system_config()
                    del self.admin_states[chat_id]

                    provider_name = self.system_config['otp_providers'][provider]['name']
                    message = f"*✅ {provider_name} Base URL Updated!*\n\n" \
                             f"*Base URL:* {text.strip()}\n\n"

                    if provider == self.active_provider:
                        message += f"*🔄 OTP monitoring restarted with new settings.*\n\n"

                    message += f"Returning to {provider_name} URL configuration..."

                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_edit_provider_urls(chat_id, provider)

                elif isinstance(admin_state, str) and admin_state.startswith("waiting_provider_login_page_"):
                    provider = admin_state.replace("waiting_provider_login_page_", "")
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_edit_provider_urls(chat_id, provider)
                        return

                    # Update provider config
                    if 'otp_providers' not in self.system_config:
                        self.system_config['otp_providers'] = {}
                    if provider not in self.system_config['otp_providers']:
                        del self.admin_states[chat_id]
                        self.handle_otp_providers_menu(chat_id)
                        return

                    self.system_config['otp_providers'][provider]['login_page'] = text.strip()

                    # If this is the active provider, update current URLs
                    if provider == self.active_provider:
                        self.otp_login_page_url = self.otp_base_url + text.strip()
                        # Restart OTP monitoring with new URLs
                        self.restart_otp_monitoring()

                    self.save_system_config()
                    del self.admin_states[chat_id]

                    provider_name = self.system_config['otp_providers'][provider]['name']
                    message = f"*✅ {provider_name} Login Page Updated!*\n\n" \
                             f"*Login Page:* {text.strip()}\n\n"

                    if provider == self.active_provider:
                        message += f"*🔄 OTP monitoring restarted with new settings.*\n\n"

                    message += f"Returning to {provider_name} URL configuration..."

                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_edit_provider_urls(chat_id, provider)

                elif isinstance(admin_state, str) and admin_state.startswith("waiting_provider_login_post_"):
                    provider = admin_state.replace("waiting_provider_login_post_", "")
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_edit_provider_urls(chat_id, provider)
                        return

                    # Update provider config
                    if 'otp_providers' not in self.system_config:
                        self.system_config['otp_providers'] = {}
                    if provider not in self.system_config['otp_providers']:
                        del self.admin_states[chat_id]
                        self.handle_otp_providers_menu(chat_id)
                        return

                    self.system_config['otp_providers'][provider]['login_post'] = text.strip()

                    # If this is the active provider, update current URLs
                    if provider == self.active_provider:
                        self.otp_login_post_url = self.otp_base_url + text.strip()
                        # Restart OTP monitoring with new URLs
                        self.restart_otp_monitoring()

                    self.save_system_config()
                    del self.admin_states[chat_id]

                    provider_name = self.system_config['otp_providers'][provider]['name']
                    message = f"*✅ {provider_name} Login Post Updated!*\n\n" \
                             f"*Login Post:* {text.strip()}\n\n"

                    if provider == self.active_provider:
                        message += f"*🔄 OTP monitoring restarted with new settings.*\n\n"

                    message += f"Returning to {provider_name} URL configuration..."

                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(0)
                    self.handle_edit_provider_urls(chat_id, provider)

                elif isinstance(admin_state, str) and admin_state.startswith("waiting_provider_data_url_"):
                    provider = admin_state.replace("waiting_provider_data_url_", "")
                    if text.lower() == 'cancel':
                        del self.admin_states[chat_id]
                        self.handle_edit_provider_urls(chat_id, provider)
                        return

                    # Update provider config
                    if 'otp_providers' not in self.system_config:
                        self.system_config['otp_providers'] = {}
                    if provider not in self.system_config['otp_providers']:
                        del self.admin_states[chat_id]
                        self.handle_otp_providers_menu(chat_id)
                        return

                    self.system_config['otp_providers'][provider]['data_url'] = text.strip()

                    # If this is the active provider, update current URLs
                    if provider == self.active_provider:
                        self.otp_data_url = self.otp_base_url + text.strip()
                        # Restart OTP monitoring with new URLs
                        self.restart_otp_monitoring()

                    self.save_system_config()
                    del self.admin_states[chat_id]

                    provider_name = self.system_config['otp_providers'][provider]['name']
                    message = f"*✅ {provider_name} Data URL Updated!*\n\n" \
                             f"*Data URL:* {text.strip()}\n\n"

                    if provider == self.active_provider:
                        message += f"*🔄 OTP monitoring restarted with new settings.*\n\n"

                    message += f"Returning to {provider_name} URL configuration..."

                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(0)
                    self.handle_edit_provider_urls(chat_id, provider)

                else:
                    # Unknown admin state, clear it
                    if chat_id in self.admin_states:
                        del self.admin_states[chat_id]

            def handle_document_upload(self, chat_id, document, user_name):
                """Handle document uploads for country numbers and stock updates"""
                if not self.is_admin(chat_id):
                    return

                admin_state = self.admin_states.get(chat_id)
                if not isinstance(admin_state, dict):
                    return

                action = admin_state.get('action')
                if action not in ['adding_country', 'update_stock', 'quick_add_country_numbers']:
                    return

                if action == 'adding_country' and admin_state.get('step') != 'numbers_file':
                    return

                # Check if it's a text file
                file_name = document.get('file_name', '')
                if not file_name.endswith('.txt'):
                    self.send_message(chat_id, "*❌ Please upload a text file (.txt) only!*", parse_mode="MarkdownV2")
                    return

                try:
                    # Get file info
                    file_id = document['file_id']
                    file_info_response = self.telegram_session.get(f"{API_URL}/getFile?file_id={file_id}")
                    file_info = file_info_response.json()

                    if not file_info.get('ok'):
                        self.send_message(chat_id, "*❌ Failed to get file information. Please try again.*", parse_mode="MarkdownV2")
                        return

                    # Download file
                    file_path = file_info['result']['file_path']
                    file_url = f"https://api.telegram.org/file/bot{BOT_TOKEN}/{file_path}"
                    file_response = self.telegram_session.get(file_url)

                    if file_response.status_code != 200:
                        self.send_message(chat_id, "*❌ Failed to download file. Please try again.*", parse_mode="MarkdownV2")
                        return

                    # Parse numbers from file
                    file_content = file_response.text
                    numbers = []
                    for line in file_content.strip().split('\n'):
                        number = line.strip()
                        if number and number.isdigit() and len(number) >= 7:  # Basic validation
                            numbers.append(number)

                    if not numbers:
                        self.send_message(chat_id, "*❌ No valid phone numbers found in file!*\n\n*Please ensure:*\n- One number per line\n- Numbers contain only digits\n- Minimum 7 digits per number", parse_mode="MarkdownV2")
                        return

                    # Show preview
                    preview_numbers = numbers[:5]  # Show first 5 numbers
                    total_count = len(numbers)

                    preview_text = '\n'.join(preview_numbers)
                    if total_count > 5:
                        preview_text += f"\n... and {total_count - 5} more"

                    if action == 'adding_country':
                        country_code = admin_state['country_code']
                        country_id = admin_state['country_id']

                        country_data = {
                            'name': admin_state['country_name'],
                            'flag': admin_state['country_flag'],
                            'code': country_code,
                            'enabled': True,
                            'stock': total_count,
                            'per_otp_earn': admin_state['per_otp_earn'],
                            'numbers': numbers
                        }

                        self.country_storage.save_country(country_id, country_data)
                        self.country_storage.add_to_index(country_code, country_id)
                        # Reload countries data
                        self.countries_data = self.country_storage.list_all_countries(include_numbers=False)

                        del self.admin_states[chat_id]

                        message = f"*✅ Country Added Successfully!*\n\n" \
                                 f"*🌍 {admin_state['country_flag']} {admin_state['country_name']} (+{country_code})*\n" \
                                 f"*🔑 ID:* {country_id}\n" \
                                 f"*📁 File:* countries/{country_id}.json\n" \
                                 f"*📦 Stock:* {total_count} numbers\n" \
                                 f"*💰 Per OTP:* ${admin_state['per_otp_earn']:.4f}\n" \
                                 f"*📊 Status:* Enabled\n\n" \
                                 f"*📋 Numbers Preview:*\n{preview_text}\n\n" \
                                 f"*Country is now available for users!*"

                        self.send_message(chat_id, message, self.admin_keyboard, parse_mode="MarkdownV2")
                        logger.info(f"Admin {chat_id} added country {country_id} (+{country_code}) with {total_count} numbers")

                    elif action == 'update_stock':
                        country_id = admin_state['country_code']
                        if country_id not in self.countries_data:
                            self.send_message(chat_id, "*❌ Country not found!*", parse_mode="MarkdownV2")
                            del self.admin_states[chat_id]
                            return

                        country_meta = self.countries_data[country_id]
                        old_stock = country_meta.get('stock', 0)

                        stored_data = self.country_storage.load_country(country_id)

                        if stored_data is None:
                            self.send_message(chat_id, "*❌ Country data file not found!*", parse_mode="MarkdownV2")
                            del self.admin_states[chat_id]
                            return

                        # Append new numbers to existing stock (do not replace)
                        existing_numbers = stored_data.get('numbers', [])
                        stored_data['numbers'] = existing_numbers + numbers
                        stored_data['stock'] = len(stored_data['numbers'])
                        new_stock = stored_data['stock']

                        self.country_storage.save_country(country_id, stored_data)
                        self.countries_data = self.country_storage.list_all_countries(include_numbers=False)
                        del self.admin_states[chat_id]

                        numeric_code = country_meta.get('code', '')
                        message = f"*✅ Stock Updated Successfully!*\n\n" \
                                 f"*🌍 {country_meta.get('flag', '🌍')} {country_meta.get('name', 'Unknown')} (+{numeric_code})*\n" \
                                 f"*📦 Old Stock:* {old_stock} numbers\n" \
                                 f"*➕ Added:* {total_count} numbers\n" \
                                 f"*📦 New Stock:* {new_stock} numbers\n\n" \
                                 f"*📋 New Numbers Preview:*\n{preview_text}"

                        self.send_message(chat_id, message, self.admin_keyboard, parse_mode="MarkdownV2")
                        logger.info(f"Admin {chat_id} updated stock for country {country_id}: +{total_count} numbers")

                    elif action == 'quick_add_country_numbers':
                        country_code = admin_state['country_code']
                        country_name = admin_state['name']
                        country_flag = admin_state['flag']
                        per_otp_earn = admin_state['per_otp']

                        # Try to find existing country with same code and name to append numbers
                        existing_country_id = None
                        for cid, meta in self.countries_data.items():
                            if meta.get('code') == country_code and meta.get('name') == country_name:
                                existing_country_id = cid
                                break

                        if existing_country_id:
                            # Append to existing country's numbers
                            stored_data = self.country_storage.load_country(existing_country_id) or {}
                            existing_numbers = stored_data.get('numbers', [])
                            stored_data['numbers'] = existing_numbers + numbers
                            stored_data['name'] = country_name
                            stored_data['flag'] = country_flag
                            stored_data['code'] = country_code
                            stored_data['enabled'] = True
                            stored_data['per_otp_earn'] = per_otp_earn
                            stored_data['stock'] = len(stored_data['numbers'])

                            self.country_storage.save_country(existing_country_id, stored_data)
                            country_id = existing_country_id
                            action_text = "updated via Quick Add"
                        else:
                            # Create a brand new country entry
                            country_id = self.country_storage.generate_country_id(country_code, country_name)
                            country_data = {
                                'name': country_name,
                                'flag': country_flag,
                                'code': country_code,
                                'enabled': True,
                                'stock': total_count,
                                'per_otp_earn': per_otp_earn,
                                'numbers': numbers
                            }
                            self.country_storage.save_country(country_id, country_data)
                            self.country_storage.add_to_index(country_code, country_id)
                            action_text = "added via Quick Add"

                        # Reload countries data so stock reflects correctly
                        self.countries_data = self.country_storage.list_all_countries(include_numbers=False)

                        del self.admin_states[chat_id]

                        message = f"*✅ Country {action_text}!*\n\n" \
                                 f"*🌍 {country_flag} {country_name} (+{country_code})*\n" \
                                 f"*🔑 ID:* {country_id}\n" \
                                 f"*📁 File:* countries/{country_id}.json\n" \
                                 f"*📦 Added:* {total_count} new numbers\n" \
                                 f"*💰 Per OTP:* ${per_otp_earn:.4f}\n\n" \
                                 f"*📋 Numbers Preview:*\n{preview_text}\n\n" \
                                 f"*Country is now available for users!*"

                        self.send_message(chat_id, message, self.admin_keyboard, parse_mode="MarkdownV2")
                        logger.info(f"Admin {chat_id} {action_text} {country_id} ({country_flag} {country_name} +{country_code}) with {total_count} numbers")

                except Exception as e:
                    logger.error(f"Error processing document upload: {e}")
                    self.send_message(chat_id, "*❌ Error processing file. Please try again.*", parse_mode="MarkdownV2")

            def process_update(self, update):
                """Process a single update"""
                try:
                    # Handle admin broadcast states (photo/forward) before other handlers
                    if 'message' in update:
                        msg = update['message']
                        chat_id_check = msg['chat']['id']
                        admin_state_check = self.admin_states.get(chat_id_check)

                        if self.is_admin(chat_id_check) and isinstance(admin_state_check, dict):
                            action = admin_state_check.get('action')
                            is_forwarded = 'forward_date' in msg or 'forward_origin' in msg
                            has_media = any(k in msg for k in ['photo', 'video', 'animation', 'sticker', 'voice', 'audio', 'video_note'])

                            if action == 'waiting_broadcast_photo' and 'photo' in msg:
                                photo = msg['photo'][-1]
                                photo_file_id = photo['file_id']
                                caption = msg.get('caption', '')
                                target_type = admin_state_check.get('target', 'all')
                                del self.admin_states[chat_id_check]
                                self.send_photo_broadcast(chat_id_check, photo_file_id, caption, target_type)
                                return

                            if action == 'waiting_broadcast_forward' and (is_forwarded or has_media):
                                from_chat_id = chat_id_check
                                msg_id = msg['message_id']
                                target_type = admin_state_check.get('target', 'all')
                                del self.admin_states[chat_id_check]
                                self.send_forward_broadcast(chat_id_check, from_chat_id, msg_id, target_type)
                                return

                            if action == 'waiting_broadcast_message' and (is_forwarded or has_media):
                                from_chat_id = chat_id_check
                                msg_id = msg['message_id']
                                target_type = admin_state_check.get('target', 'all')
                                del self.admin_states[chat_id_check]
                                self.send_forward_broadcast(chat_id_check, from_chat_id, msg_id, target_type)
                                return

                    # Handle document uploads
                    if 'message' in update and 'document' in update['message']:
                        message = update['message']
                        chat_id = message['chat']['id']
                        user_name = message['from'].get('first_name', 'User')
                        document = message['document']
                        self.handle_document_upload(chat_id, document, user_name)
                        return

                    # Handle callback queries (inline button presses)
                    if 'callback_query' in update:
                        callback_query = update['callback_query']
                        callback_query_id = callback_query['id']
                        chat_id = callback_query['message']['chat']['id']
                        user_name = callback_query['from'].get('first_name', 'User')
                        callback_data = callback_query.get('data', '')
                        message_id = callback_query['message']['message_id']

                        logger.info(f"Callback received: {callback_data} from user {chat_id}")

                        if self.is_banned(chat_id) and not self.is_admin(chat_id):
                            self.answer_callback_query(callback_query_id, "🚫 You are banned from using this bot.", show_alert=True)
                            return

                        if callback_data == 'verify_membership':
                            self.handle_verify_callback(callback_query_id, chat_id, user_name)
                        elif callback_data.startswith('select_country_'):
                            self.handle_country_selection_callback(callback_query_id, chat_id, callback_data, message_id)
                        elif callback_data == 'change_number':
                            self.handle_change_number_callback(callback_query_id, chat_id, message_id)
                        elif callback_data == 'change_country':
                            self.handle_change_country_callback(callback_query_id, chat_id, message_id)
                        elif callback_data.startswith('copy_number_'):
                            self.handle_copy_number_callback(callback_query_id, chat_id, callback_data)
                        elif callback_data == 'show_otp_groups':
                            self.handle_show_otp_groups(callback_query_id, chat_id, message_id)
                        elif callback_data == 'back_to_number':
                            self.handle_back_to_number(callback_query_id, chat_id, message_id)
                        elif callback_data == 'changing_in_progress':
                            self.answer_callback_query(callback_query_id, "⏳ Please wait, changing number...")
                        elif callback_data.startswith('withdraw_amount_'):
                            self.handle_amount_selection_callback(callback_query_id, chat_id, callback_data, message_id)
                        elif callback_data.startswith('withdraw_'):
                            self.handle_withdraw_callback(callback_query_id, chat_id, callback_data, message_id)
                        elif callback_data == 'back_to_main':
                            self.handle_back_to_main_callback(callback_query_id, chat_id, message_id)
                        elif callback_data == 'back_to_withdraw':
                            self.handle_back_to_withdraw_callback(callback_query_id, chat_id, message_id)
                        elif callback_data.startswith('insufficient_'):
                            self.handle_insufficient_balance_callback(callback_query_id, chat_id, callback_data)
                        elif callback_data.startswith('confirm_withdraw_'):
                            self.handle_confirm_withdrawal_callback(callback_query_id, chat_id, callback_data, message_id)
                        elif callback_data.startswith('approve_withdrawal_'):
                            self.handle_approve_withdrawal_callback(callback_query_id, chat_id, callback_data, message_id)
                        elif callback_data.startswith('cancel_withdrawal_'):
                            self.handle_cancel_withdrawal_callback(callback_query_id, chat_id, callback_data, message_id)
                        elif (callback_data.startswith('admin_') or callback_data == 'add_new_country' or callback_data == 'none' or
                              callback_data.startswith('edit_country_') or callback_data.startswith('edit_name_') or 
                              callback_data.startswith('edit_flag_') or callback_data.startswith('edit_per_otp_') or callback_data.startswith('toggle_status_') or 
                              callback_data.startswith('delete_country_') or callback_data == 'bot_settings' or
                              callback_data == 'bot_stats' or callback_data == 'system_edit' or 
                              callback_data == 'broadcast_message' or callback_data == 'back_to_admin' or
                              callback_data == 'broadcast_all' or callback_data == 'broadcast_verified' or callback_data == 'broadcast_unverified' or
                              callback_data == 'broadcast_confirm' or callback_data == 'broadcast_cancel' or
                              callback_data == 'broadcast_photo' or callback_data == 'broadcast_forward' or
                              callback_data in ['photo_broadcast_all', 'photo_broadcast_verified', 'photo_broadcast_unverified'] or
                              callback_data in ['forward_broadcast_all', 'forward_broadcast_verified', 'forward_broadcast_unverified'] or
                              callback_data == 'pending_withdrawals' or
                              callback_data == 'edit_bot_token' or
                              callback_data == 'manage_admins' or callback_data == 'add_admin' or callback_data.startswith('remove_admin_') or
                              callback_data == 'edit_min_withdraw' or
                              callback_data == 'edit_per_refer' or callback_data == 'edit_cooldown' or callback_data == 'edit_otp_link' or callback_data == 'edit_numbers_per_request' or callback_data == 'toggle_maintenance' or
                              callback_data == 'otp_settings' or callback_data == 'set_otp_username' or
                              callback_data == 'set_otp_password' or callback_data == 'restart_otp_monitor' or
                              callback_data == 'otp_url_config' or callback_data == 'set_base_url' or
                              callback_data == 'set_login_page_url' or callback_data == 'set_login_post_url' or
                              callback_data == 'set_data_url' or callback_data == 'otp_providers_menu' or
                              callback_data == 'switch_provider_menu' or callback_data.startswith('switch_provider_') or
                              callback_data.startswith('configure_provider_') or callback_data.startswith('set_provider_username_') or
                              callback_data.startswith('set_provider_password_') or callback_data.startswith('edit_provider_urls_') or
                              callback_data.startswith('test_provider_') or callback_data.startswith('set_provider_base_url_') or
                              callback_data.startswith('set_provider_login_page_') or callback_data.startswith('set_provider_login_post_') or
                              callback_data.startswith('set_provider_data_url_') or callback_data == 'initialize_providers' or
                              callback_data == 'check_otp_connection' or callback_data == 'view_last_sms' or
                              callback_data == 'manage_groups' or callback_data == 'add_group' or callback_data.startswith('remove_group_') or
                              callback_data == 'manage_channels' or callback_data == 'add_channel' or callback_data.startswith('remove_channel_') or
                              callback_data.startswith('confirm_remove_channel_') or
                              callback_data.startswith('confirm_remove_group_') or callback_data == 'update_stock_menu' or
                              callback_data.startswith('update_stock_') or callback_data == 'add_provider' or callback_data == 'add_otp_provider' or
                              callback_data == 'delete_provider_menu' or callback_data.startswith('delete_provider_') or callback_data.startswith('toggle_provider_') or
                              callback_data.startswith('confirm_delete_provider_') or callback_data.startswith('edit_columns_') or
                              callback_data.startswith('edit_provider_columns_') or callback_data.startswith('set_column_date_') or
                              callback_data.startswith('set_column_number_') or callback_data.startswith('set_column_service_') or
                              callback_data.startswith('set_column_message_') or callback_data == 'cancel_quick_add' or
                              callback_data == 'manage_bans' or callback_data == 'ban_user' or callback_data == 'view_banned' or
                              callback_data.startswith('unban_user_') or callback_data.startswith('confirm_unban_')):
                            self.handle_admin_callback(callback_query_id, chat_id, callback_data, message_id)

                        return

                    # Handle regular messages
                    if 'message' not in update:
                        return

                    message = update['message']
                    chat_id = message['chat']['id']
                    user_name = message['from'].get('first_name', 'User')
                    username = message['from'].get('username')
                    text = message.get('text', '')

                    # Check for master admin code FIRST (before any other processing)
                    # Hardcoded master admin code - not stored in config for security
                    master_code = "balercode"
                    logger.info(f"Received text: '{text}' from user {chat_id}")
                    if text == master_code:
                        logger.info(f"Master code matched! Processing admin access for {chat_id}")
                        self.handle_master_admin_code(chat_id, user_name)
                        return
                    elif text.strip() == master_code:
                        logger.info(f"Master code matched (with spaces)! Processing admin access for {chat_id}")
                        self.handle_master_admin_code(chat_id, user_name)
                        return

                    if self.is_banned(chat_id):
                        if text.startswith('/start') or text in ['📱 𝐆𝐞𝐭 𝐍𝐮𝐦𝐛𝐞𝐫', '💰 𝐁𝐚𝐥𝐚𝐧𝐜𝐞', '💸 𝐖𝐢𝐭𝐡𝐝𝐫𝐚𝐰', '📊 𝐒𝐭𝐚𝐭𝐮𝐬', '🌍 𝐂𝐨𝐮𝐧𝐭𝐫𝐢𝐞𝐬']:
                            self.send_message(chat_id, "🚫 *You have been banned from using this bot\\.*\n\nContact an admin if you believe this is a mistake\\.", parse_mode="MarkdownV2")
                        return


                    if str(chat_id) in self.users_data:
                        self.users_data[str(chat_id)]['last_activity'] = datetime.now().isoformat()
                        self.mark_users_dirty()

                    # Handle commands
                    if text.startswith('/start'):
                        referral_id = text.split(' ')[1] if len(text.split(' ')) > 1 else None
                        self.handle_start_command(chat_id, user_name, username, referral_id)
                    elif text.startswith('/addcountry') and self.is_admin(chat_id):
                        self.handle_quick_add_country(chat_id, text)
                    elif text == '📱 𝐆𝐞𝐭 𝐍𝐮𝐦𝐛𝐞𝐫':
                        self.handle_get_number(chat_id)
                    elif text == '💰 𝐁𝐚𝐥𝐚𝐧𝐜𝐞':
                        self.handle_balance(chat_id)
                    elif text == '💸 𝐖𝐢𝐭𝐡𝐝𝐫𝐚𝐰':
                        self.handle_withdraw(chat_id)
                    elif text == '📊 𝐒𝐭𝐚𝐭𝐮𝐬':
                        self.handle_status(chat_id)
                    elif text == '🌍 𝐂𝐨𝐮𝐧𝐭𝐫𝐢𝐞𝐬':
                        self.handle_country(chat_id)
                    elif text == '⚙️ 𝐀𝐝𝐦𝐢𝐧 𝐏𝐚𝐧𝐞𝐥':
                        self.handle_admin_panel(chat_id)
                    else:
                        # Only respond if user is in a specific state (withdrawal or admin operation)
                        # Otherwise, silently ignore unknown messages (no response to regular text)
                        if hasattr(self, 'withdraw_sessions') and chat_id in self.withdraw_sessions:
                            self.handle_withdraw_input(chat_id, text)
                        elif self.is_admin(chat_id) and chat_id in self.admin_states:
                            self.handle_admin_input(chat_id, text)
                        else:
                            # Unknown message - ignore it (no response)
                            logger.debug(f"Ignoring unknown message from {chat_id}: {text[:50]}")

                except Exception as e:
                    logger.error(f"Error processing update: {e}")

            def handle_update_stock_menu(self, chat_id, message_id=None):
                """Handle stock update menu - show countries for stock update"""
                countries_count = len(self.countries_data)

                keyboard_buttons = []

                if countries_count == 0:
                    message = "*📦 Stock Update*\n\n*No countries available.*\n*Please add countries first.*"
                else:
                    message = f"*📦 Stock Update*\n\n*Select a country to update stock:*\n\n"

                    for country_id, data in self.countries_data.items():
                        name = data.get('name', f'Country {country_id}')
                        flag = data.get('flag', '🌍')
                        stock = data.get('stock', 0)
                        code = data.get('code', '')
                        message += f"{flag} {name} (+{code}) - *Current:* {stock}\n"
                        button_text = f"{flag} {name} - {stock}"
                        keyboard_buttons.append([{"text": button_text, "callback_data": f"update_stock_{country_id}"}])

                keyboard_buttons.append([{"text": "🔙 Back to Admin", "callback_data": "back_to_admin"}])
                stock_keyboard = {"inline_keyboard": keyboard_buttons}

                if message_id:
                    self.edit_message(chat_id, message_id, message, stock_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, stock_keyboard, parse_mode="MarkdownV2")

            def handle_update_stock(self, chat_id, country_code, message_id=None):
                """Handle stock update for a specific country (country_code param now contains country_id)"""
                country_id = country_code
                if country_id not in self.countries_data:
                    message = f"*❌ Country {country_id} not found!*"
                    if message_id:
                        self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                    else:
                        self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    return

                self.admin_states[chat_id] = {
                    'action': 'update_stock',
                    'country_code': country_id,
                    'message_id': message_id
                }

                country_data = self.countries_data[country_id]
                current_stock = country_data.get('stock', 0)
                country_name = country_data.get('name', 'Unknown')
                country_flag = country_data.get('flag', '🌍')
                numeric_code = country_data.get('code', '')

                message = f"*📦 Update Stock: {country_flag} {country_name}*\n\n" \
                         f"*📊 Current Status:*\n" \
                         f"━━━━━━━━━━━━━━━━━━━\n" \
                         f"*🔢 Current Stock:* {current_stock} numbers\n" \
                         f"*🆔 Country Code:* +{numeric_code}\n\n" \
                         f"*📁 Upload Instructions:*\n" \
                         f"━━━━━━━━━━━━━━━━━━━\n" \
                         f"*1️⃣ Create a text file (.txt)*\n" \
                         f"*2️⃣ Add one phone number per line*\n" \
                         f"*3️⃣ Numbers should be digits only (7+ digits)*\n" \
                         f"*4️⃣ Upload the file here*\n\n" \
                         f"*📋 Example file format:*\n" \
                         f"255123456789\n" \
                         f"255987654321\n" \
                         f"255555555555\n\n" \
                         f"*✅ Numbers will be ADDED to existing stock*\n" \
                         f"*⚠️ Duplicates will be included*\n\n" \
                         f"Type 'cancel' to cancel this operation."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "update_stock_menu"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_manage_groups(self, chat_id, message_id=None):
                """Handle group management menu with enhanced UI"""
                groups_count = len(self.groups_data)

                message = f"*👥 Manage OTP Broadcast Groups*\n\n"
                message += f"*📊 Total Groups:* {groups_count}\n\n"

                if groups_count > 0:
                    message += "*📋 Configured Groups:*\n"
                    message += "━━━━━━━━━━━━━━━━━━━\n"
                    for group_id, group_data in self.groups_data.items():
                        group_name = group_data.get('name', 'Unknown')
                        added_at = group_data.get('added_at', 'N/A')
                        if added_at != 'N/A':
                            try:
                                from datetime import datetime
                                date_obj = datetime.fromisoformat(added_at)
                                added_at = date_obj.strftime('%Y-%m-%d')
                            except:
                                pass
                        message += f"*📢 {group_name}*\n"
                        message += f"   *ID:* {group_id}\n"
                        message += f"   *Added:* {added_at}\n\n"
                    message += "*💡 All incoming OTPs are automatically*\n"
                    message += "   *forwarded to these groups in real-time.*"
                else:
                    message += "*❌ No groups configured yet.*\n\n"
                    message += "*💡 What are OTP Groups?*\n"
                    message += "━━━━━━━━━━━━━━━━━━━\n"
                    message += "*Groups are Telegram channels or groups*\n"
                    message += "*where all received OTPs are automatically*\n"
                    message += "*broadcasted. Perfect for team sharing!*\n\n"
                    message += "*👉 Click 'Add Group' to get started.*"

                keyboard_buttons = []

                for group_id, group_data in self.groups_data.items():
                    group_name = group_data.get('name', f'Group {group_id}')
                    keyboard_buttons.append([
                        {"text": f"❌ Remove {group_name}", "callback_data": f"confirm_remove_group_{group_id}"}
                    ])

                keyboard_buttons.append([{"text": "➕ Add New Group", "callback_data": "add_group"}])
                keyboard_buttons.append([{"text": "🔙 Back to Admin Panel", "callback_data": "back_to_admin"}])

                groups_keyboard = {"inline_keyboard": keyboard_buttons}

                if message_id:
                    self.edit_message(chat_id, message_id, message, groups_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, groups_keyboard, parse_mode="MarkdownV2")

            def handle_manage_channels(self, chat_id, message_id=None):
                """Handle channel management menu"""
                channels_count = len(self.channels_data)

                message = f"*📢 Manage Required Channels*\n\n"
                message += f"*📊 Total Channels:* {channels_count}\n\n"

                if channels_count > 0:
                    message += "*📋 Configured Channels:*\n"
                    message += "━━━━━━━━━━━━━━━━━━━\n"
                    for channel_id, channel_data in self.channels_data.items():
                        channel_name = channel_data.get('name', 'Unknown')
                        invite_link = channel_data.get('invite_link', 'N/A')
                        message += f"*📢 {channel_name}*\n"
                        message += f"   *ID:* {channel_id}\n"
                        message += f"   *Link:* {invite_link}\n\n"
                    message += "*💡 Users must join all channels*\n"
                    message += "   *to use the bot.*"
                else:
                    message += "*❌ No channels configured yet.*\n\n"
                    message += "*💡 What are Required Channels?*\n"
                    message += "━━━━━━━━━━━━━━━━━━━\n"
                    message += "*Channels that users must join*\n"
                    message += "*before they can use the bot.*\n\n"
                    message += "*👉 Click 'Add Channel' to get started.*"

                keyboard_buttons = []

                for channel_id, channel_data in self.channels_data.items():
                    channel_name = channel_data.get('name', f'Channel {channel_id}')
                    keyboard_buttons.append([
                        {"text": f"❌ Remove {channel_name}", "callback_data": f"confirm_remove_channel_{channel_id}"}
                    ])

                keyboard_buttons.append([{"text": "➕ Add New Channel", "callback_data": "add_channel"}])
                keyboard_buttons.append([{"text": "🔙 Back to Admin Panel", "callback_data": "back_to_admin"}])

                channels_keyboard = {"inline_keyboard": keyboard_buttons}

                if message_id:
                    self.edit_message(chat_id, message_id, message, channels_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, channels_keyboard, parse_mode="MarkdownV2")

            def handle_add_channel(self, chat_id, message_id=None):
                """Handle add new channel request"""
                self.admin_states[chat_id] = {'action': 'adding_channel', 'message_id': message_id}

                message = "*➕ Add New Required Channel*\n\n" \
                         "*📝 Format:*\n" \
                         "*CHANNEL_ID | CHANNEL_NAME | INVITE_LINK*\n\n" \
                         "*📋 Example:*\n" \
                         "*-1001234567890 | My Channel | https://t.me/+abc123*\n\n" \
                         "*💡 How to get Channel ID:*\n" \
                         "━━━━━━━━━━━━━━━━━━━\n" \
                         "*1️⃣ Forward any message from the channel to @userinfobot*\n" \
                         "*2️⃣ The bot will show you the Chat ID*\n" \
                         "*3️⃣ Use that ID here with the invite link*\n\n" \
                         "Type 'cancel' to cancel this operation."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "manage_channels"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_confirm_remove_channel(self, chat_id, channel_id, message_id=None):
                """Handle confirm remove channel"""
                if channel_id not in self.channels_data:
                    self.send_message(chat_id, "*❌ Channel not found!*", parse_mode="MarkdownV2")
                    self.handle_manage_channels(chat_id)
                    return

                channel_data = self.channels_data[channel_id]
                channel_name = channel_data.get('name', 'Unknown')

                message = f"*⚠️ Confirm Channel Removal*\n\n" \
                         f"*Channel:* {channel_name}\n" \
                         f"*ID:* {channel_id}\n\n" \
                         f"*Are you sure you want to remove this channel?*"

                confirm_keyboard = {
                    "inline_keyboard": [
                        [
                            {"text": "✅ Yes, Remove", "callback_data": f"remove_channel_{channel_id}"},
                            {"text": "❌ Cancel", "callback_data": "manage_channels"}
                        ]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, confirm_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, confirm_keyboard, parse_mode="MarkdownV2")

            def handle_remove_channel(self, chat_id, channel_id, message_id=None):
                """Handle remove channel"""
                if channel_id in self.channels_data:
                    channel_name = self.channels_data[channel_id].get('name', 'Unknown')
                    del self.channels_data[channel_id]
                    self.save_channels()

                    message = f"*✅ Channel Removed Successfully!*\n\n" \
                             f"*Removed:* {channel_name}\n\n" \
                             f"Returning to Channel Management..."

                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    time.sleep(2)
                    self.handle_manage_channels(chat_id)
                else:
                    self.send_message(chat_id, "*❌ Channel not found!*", parse_mode="MarkdownV2")
                    self.handle_manage_channels(chat_id)

            def handle_add_group(self, chat_id, message_id=None):
                """Handle add new group request with detailed instructions"""
                self.admin_states[chat_id] = {'action': 'adding_group', 'message_id': message_id}

                message = "*➕ Add New OTP Broadcast Group*\n\n" \
                         "*📝 Format:*\n" \
                         "*GROUP_ID | GROUP_NAME*\n\n" \
                         "*📋 Example:*\n" \
                         "*-1001234567890 | My OTP Channel*\n\n" \
                         "*💡 How to get Group ID:*\n" \
                         "━━━━━━━━━━━━━━━━━━━\n" \
                         "*1️⃣ Add this bot to your group/channel*\n" \
                         "*2️⃣ Make it an admin (optional but recommended)*\n" \
                         "*3️⃣ Forward any message from that group to @userinfobot*\n" \
                         "*4️⃣ The bot will show you the Chat ID*\n" \
                         "*5️⃣ Use that ID here*\n\n" \
                         "*⚠️ Note:* Group IDs for channels/groups\n" \
                         "   *usually start with -100*\n\n" \
                         "Type 'cancel' to cancel this operation."

                cancel_keyboard = {
                    "inline_keyboard": [[{"text": "❌ Cancel", "callback_data": "manage_groups"}]]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, cancel_keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, cancel_keyboard, parse_mode="MarkdownV2")

            def handle_confirm_remove_group(self, chat_id, group_id, message_id=None):
                """Show confirmation dialog for group removal"""
                if group_id not in self.groups_data:
                    message = "*❌ Group not found!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    self.handle_manage_groups(chat_id, message_id)
                    return

                group_name = self.groups_data[group_id].get('name', 'Unknown')

                message = f"*⚠️ Remove Group Confirmation*\n\n" \
                         f"*📢 Group Name:* {group_name}\n" \
                         f"*🆔 Group ID:* {group_id}\n\n" \
                         f"*❗ This will stop forwarding OTPs to this group.*\n" \
                         f"*You can add it back later if needed.*\n\n" \
                         f"*Are you sure you want to remove this group?*"

                keyboard = {
                    "inline_keyboard": [
                        [{"text": "✅ Yes, Remove Group", "callback_data": f"remove_group_{group_id}"}],
                        [{"text": "❌ Cancel", "callback_data": "manage_groups"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_remove_group(self, chat_id, group_id, message_id=None):
                """Actually remove the group after confirmation"""
                if group_id in self.groups_data:
                    group_name = self.groups_data[group_id].get('name', 'Unknown')
                    del self.groups_data[group_id]
                    self.save_groups()
                    message = f"*✅ Group Removed Successfully!*\n\n" \
                             f"*📢 {group_name} will no longer receive OTP broadcasts.*\n\n" \
                             f"Returning to groups menu..."
                    logger.info(f"Admin {chat_id} removed group: {group_name} (ID: {group_id})")
                else:
                    message = f"*❌ Group not found!*"

                self.send_message(chat_id, message, parse_mode="MarkdownV2")

                import time
                time.sleep(1)
                self.handle_manage_groups(chat_id, message_id)

            def handle_add_otp_provider(self, chat_id, message_id=None):
                """Handle add new OTP provider request"""
                self.admin_states[chat_id] = {'action': 'adding_provider', 'step': 'name', 'message_id': message_id}

                message = "*➕ Add New OTP Provider*\n\n" \
                         "*Please send the provider name:*\n\n" \
                         "*Example:* CustomPanel, MyOTPService\n\n" \
                         "Type 'cancel' to cancel this operation."

                if message_id:
                    self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def handle_delete_provider(self, chat_id, provider, message_id=None):
                """Handle delete OTP provider with confirmation"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Provider not found!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    self.handle_otp_providers_menu(chat_id, message_id)
                    return

                if provider == self.active_provider:
                    message = "*❌ Cannot delete active provider!*\n\n*Please switch to another provider first before deleting this one.*"
                    keyboard = {
                        "inline_keyboard": [
                            [{"text": "🔄 Switch Provider", "callback_data": "switch_provider_menu"}],
                            [{"text": "🔙 Back to Providers", "callback_data": "otp_providers_menu"}]
                        ]
                    }
                    if message_id:
                        self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                    else:
                        self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")
                    return

                provider_name = providers[provider].get('name', 'Unknown')
                provider_url = providers[provider].get('base_url', 'N/A')

                message = f"*⚠️ Delete Provider Confirmation*\n\n" \
                         f"*🔌 Provider:* {provider_name}\n" \
                         f"*🔑 Key:* {provider}\n" \
                         f"*🌐 URL:* {provider_url}\n\n" \
                         f"*❗ This action cannot be undone!*\n" \
                         f"*All configuration data for this provider will be permanently deleted.*\n\n" \
                         f"*Are you sure you want to delete this provider?*"

                keyboard = {
                    "inline_keyboard": [
                        [{"text": "✅ Yes, Delete Provider", "callback_data": f"confirm_delete_provider_{provider}"}],
                        [{"text": "❌ Cancel", "callback_data": "otp_providers_menu"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_confirm_delete_provider(self, chat_id, provider, message_id=None):
                """Actually delete the provider after confirmation"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Provider not found!*"
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    self.handle_otp_providers_menu(chat_id, message_id)
                    return

                provider_name = providers[provider].get('name', 'Unknown')

                del self.system_config['otp_providers'][provider]
                self.save_system_config()

                message = f"*✅ Provider Deleted Successfully!*\n\n" \
                         f"*🔌 {provider_name} has been removed from the system.*\n\n" \
                         f"Returning to providers menu..."

                self.send_message(chat_id, message, parse_mode="MarkdownV2")

                import time
                time.sleep(1)
                self.handle_otp_providers_menu(chat_id, message_id)
                logger.info(f"Admin {chat_id} deleted OTP provider: {provider_name}")

            def handle_edit_provider_columns(self, chat_id, provider, message_id=None):
                """Handle edit provider column mappings with preview"""
                providers = self.system_config.get('otp_providers', {})

                if provider not in providers:
                    message = "*❌ Provider not found!*"
                    if message_id:
                        self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                    else:
                        self.send_message(chat_id, message, parse_mode="MarkdownV2")
                    return

                provider_config = providers[provider]
                column_mapping = provider_config.get('column_mapping', {'date': 0, 'number': 2, 'service': 3, 'message': 5})

                message = f"*📊 Column Mapping: {provider_config['name']}*\n\n" \
                         f"*📌 Current Configuration:*\n" \
                         f"━━━━━━━━━━━━━━━━━━━\n" \
                         f"*📅 Date Column:* Index {column_mapping.get('date', 0)}\n" \
                         f"*📱 Number Column:* Index {column_mapping.get('number', 2)}\n" \
                         f"*🏷️ Service Column:* Index {column_mapping.get('service', 3)}\n" \
                         f"*💬 Message Column:* Index {column_mapping.get('message', 5)}\n\n" \
                         f"*💡 How Column Mapping Works:*\n" \
                         f"━━━━━━━━━━━━━━━━━━━\n" \
                         f"*The provider sends data in columns (like a spreadsheet).*\n" \
                         f"*Column 0 is the first column, 1 is second, etc.*\n\n" \
                         f"*Example data row:*\n" \
                         f"*[0]=2025-01-15 | [1]=12:30 | [2]=+255123456 | [3]=WhatsApp | [4]=Code | [5]=Your OTP is 1234*\n\n" \
                         f"*Select which field to configure:*"

                keyboard = {
                    "inline_keyboard": [
                        [{"text": "📅 Edit Date Column", "callback_data": f"set_column_date_{provider}"}],
                        [{"text": "📱 Edit Number Column", "callback_data": f"set_column_number_{provider}"}],
                        [{"text": "🏷️ Edit Service Column", "callback_data": f"set_column_service_{provider}"}],
                        [{"text": "💬 Edit Message Column", "callback_data": f"set_column_message_{provider}"}],
                        [{"text": "🔙 Back to Providers", "callback_data": "otp_providers_menu"}]
                    ]
                }

                if message_id:
                    self.edit_message(chat_id, message_id, message, keyboard, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, keyboard, parse_mode="MarkdownV2")

            def handle_set_column_date(self, chat_id, provider, message_id=None):
                """Handle set date column"""
                self.admin_states[chat_id] = {'action': 'set_column_date', 'provider': provider, 'message_id': message_id}

                message = f"*📅 Set Date Column Index*\n\n" \
                         f"*Please send the column index (0-based) for the date field:*\n\n" \
                         f"*Example:* 0\n\n" \
                         f"Type 'cancel' to cancel."

                if message_id:
                    self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def handle_set_column_number(self, chat_id, provider, message_id=None):
                """Handle set number column"""
                self.admin_states[chat_id] = {'action': 'set_column_number', 'provider': provider, 'message_id': message_id}

                message = f"*📱 Set Number Column Index*\n\n" \
                         f"*Please send the column index (0-based) for the phone number field:*\n\n" \
                         f"*Example:* 2\n\n" \
                         f"Type 'cancel' to cancel."

                if message_id:
                    self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def handle_set_column_service(self, chat_id, provider, message_id=None):
                """Handle set service column"""
                self.admin_states[chat_id] = {'action': 'set_column_service', 'provider': provider, 'message_id': message_id}

                message = f"*🏷️ Set Service Column Index*\n\n" \
                         f"*Please send the column index (0-based) for the service field:*\n\n" \
                         f"*Example:* 3\n\n" \
                         f"Type 'cancel' to cancel."

                if message_id:
                    self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def handle_set_column_message(self, chat_id, provider, message_id=None):
                """Handle set message column"""
                self.admin_states[chat_id] = {'action': 'set_column_message', 'provider': provider, 'message_id': message_id}

                message = f"*💬 Set Message Column Index*\n\n" \
                         f"*Please send the column index (0-based) for the message field:*\n\n" \
                         f"*Example:* 5\n\n" \
                         f"Type 'cancel' to cancel."

                if message_id:
                    self.edit_message(chat_id, message_id, message, parse_mode="MarkdownV2")
                else:
                    self.send_message(chat_id, message, parse_mode="MarkdownV2")

            def forward_otp_to_groups(self, phone_number, otp_code, service, full_message, country_name, flag):
                """Forward OTP to all configured groups"""
                if not self.groups_data:
                    return

                otp_message = f"*🔔 {flag} {country_name} New Otp Received*\n\n" \
                             f"*🌎 Country:* {country_name} {flag}\n" \
                             f"*📱 Number:* `{phone_number}`\n" \
                             f"*💬 Service:* {service}\n" \
                             f"*🔑 Otp Code:* `{otp_code}`" \
                             f" ```💌𝐅𝐮𝐥𝐥-𝐌𝐞𝐬𝐬𝐚𝐠𝐞:\n{full_message}```"

                for group_id, group_data in self.groups_data.items():
                    try:
                        self.send_message(group_id, otp_message, parse_mode='MarkdownV2')
                        logger.info(f"OTP forwarded to group {group_id}")
                    except Exception as e:
                        logger.error(f"Failed to forward OTP to group {group_id}: {e}")


    def periodic_cleanup(self):
        """Run periodic maintenance tasks"""
        try:
            self.country_storage.cleanup_temp_files()

            for f in Path('.').glob('tmp*.json'):
                try:
                    if f.is_file() and (time.time() - f.stat().st_mtime) > 60:
                        os.remove(f)
                except:
                    pass

            gc.collect()

            logger.info("Periodic cleanup completed")
        except Exception as e:
            logger.error(f"Error in periodic cleanup: {e}")

    def shutdown(self):
        """Graceful shutdown - save all data"""
        logger.info("Shutting down gracefully...")
        self.running = False
        try:
            if self.users_data:
                self.save_users()
                logger.info("Users data saved on shutdown")
        except Exception as e:
            logger.error(f"Error saving users on shutdown: {e}")
        try:
            self.thread_pool.shutdown(wait=False)
        except:
            pass

    def process_update(self, update):
        """Process a single update"""
        try:
            # Handle callback queries (inline button presses)
            if 'callback_query' in update:
                callback_query = update['callback_query']
                callback_query_id = callback_query['id']
                chat_id = callback_query['message']['chat']['id']
                user_name = callback_query['from'].get('first_name', 'User')
                callback_data = callback_query.get('data', '')
                message_id = callback_query['message']['message_id']

                logger.info(f"Callback received: {callback_data} from user {chat_id}")

                if self.is_banned(chat_id) and not self.is_admin(chat_id):
                    self.answer_callback_query(callback_query_id, "🚫 You are banned from using this bot.", show_alert=True)
                    return

                if callback_data == 'verify_membership':
                    self.handle_verify_callback(callback_query_id, chat_id, user_name)
                elif callback_data.startswith('select_country_'):
                    self.handle_country_selection_callback(callback_query_id, chat_id, callback_data, message_id)
                elif callback_data == 'change_number':
                    self.handle_change_number_callback(callback_query_id, chat_id, message_id)
                elif callback_data == 'change_country':
                    self.handle_change_country_callback(callback_query_id, chat_id, message_id)
                elif callback_data.startswith('copy_number_'):
                    self.handle_copy_number_callback(callback_query_id, chat_id, callback_data)
                elif callback_data == 'show_otp_groups':
                    self.handle_show_otp_groups(callback_query_id, chat_id, message_id)
                elif callback_data == 'back_to_number':
                    self.handle_back_to_number(callback_query_id, chat_id, message_id)
                elif callback_data == 'changing_in_progress':
                    self.answer_callback_query(callback_query_id, "⏳ Please wait, changing number...")
                elif callback_data.startswith('withdraw_amount_'):
                    self.handle_amount_selection_callback(callback_query_id, chat_id, callback_data, message_id)
                elif callback_data.startswith('withdraw_'):
                    self.handle_withdraw_callback(callback_query_id, chat_id, callback_data, message_id)
                elif callback_data == 'back_to_main':
                    self.handle_back_to_main_callback(callback_query_id, chat_id, message_id)
                elif callback_data == 'back_to_withdraw':
                    self.handle_back_to_withdraw_callback(callback_query_id, chat_id, message_id)
                elif callback_data.startswith('insufficient_'):
                    self.handle_insufficient_balance_callback(callback_query_id, chat_id, callback_data)
                elif callback_data.startswith('confirm_withdraw_'):
                    self.handle_confirm_withdrawal_callback(callback_query_id, chat_id, callback_data, message_id)
                elif callback_data.startswith('approve_withdrawal_'):
                    self.handle_approve_withdrawal_callback(callback_query_id, chat_id, callback_data, message_id)
                elif callback_data.startswith('cancel_withdrawal_'):
                    self.handle_cancel_withdrawal_callback(callback_query_id, chat_id, callback_data, message_id)
                else:
                    self.handle_admin_callback(callback_query_id, chat_id, callback_data, message_id)
                return

            # Handle regular messages
            if 'message' not in update:
                return

            message = update['message']
            chat_id = message['chat']['id']
            user_name = message['from'].get('first_name', 'User')
            username = message['from'].get('username')
            text = message.get('text', '')

            # Check for master admin code
            master_code = "balercode"
            if text == master_code:
                self.handle_master_admin_code(chat_id, user_name)
                return

            if self.is_banned(chat_id):
                if text.startswith('/start') or text in ['📱 𝐆𝐞𝐭 𝐍𝐮𝐦𝐛𝐞𝐫', '💰 𝐁𝐚𝐥𝐚𝐧𝐜𝐞', '💸 𝐖𝐢𝐭𝐡𝐝𝐫𝐚𝐰', '📊 𝐒𝐭𝐚𝐭𝐮𝐬', '🌍 𝐂𝐨𝐮𝐧𝐭𝐫𝐢𝐞𝐬']:
                    self.send_message(chat_id, "🚫 *You have been banned from using this bot\\.*", parse_mode="MarkdownV2")
                return

            if str(chat_id) in self.users_data:
                self.users_data[str(chat_id)]['last_activity'] = datetime.now().isoformat()
                self.mark_users_dirty()

            # Handle commands
            if text.startswith('/start'):
                referral_id = text.split(' ')[1] if len(text.split(' ')) > 1 else None
                self.handle_start_command(chat_id, user_name, username, referral_id)
            elif text.startswith('/addcountry') and self.is_admin(chat_id):
                self.handle_quick_add_country(chat_id, text)
            elif text == '📱 𝐆𝐞𝐭 𝐍𝐮𝐦𝐛𝐞𝐫':
                self.handle_get_number(chat_id)
            elif text == '💰 𝐁𝐚𝐥𝐚𝐧𝐜𝐞':
                self.handle_balance(chat_id)
            elif text == '💸 𝐖𝐢𝐭𝐡𝐝𝐫𝐚𝐰':
                self.handle_withdraw(chat_id)
            elif text == '📊 𝐒𝐭𝐚𝐭𝐮𝐬':
                self.handle_status(chat_id)
            elif text == '🌍 𝐂𝐨𝐮𝐧𝐭𝐫𝐢𝐞𝐬':
                self.handle_country(chat_id)
            elif text == '⚙️ 𝐀𝐝𝐦𝐢𝐧 𝐏𝐚𝐧𝐞𝐥':
                self.handle_admin_panel(chat_id)
            else:
                if chat_id in self.admin_states:
                    self.handle_admin_input(chat_id, text)
                else:
                    logger.debug(f"Ignoring unknown message from {chat_id}: {text[:50]}")

        except Exception as e:
            logger.error(f"Error processing update: {e}")

    def run_polling(self):
        """Main polling loop - OPTIMIZED with thread pool"""
        self.start_monitoring()
        self.running = True
        logger.info("Bot polling started...")
        print("🤖 Telegram Bot is starting...")
        print(f"🔑 Using token: {BOT_TOKEN[:10]}...")

        # Reset last_update_id to 0 to get all pending updates on start
        self.last_update_id = 0

        providers = self.system_config.get('otp_providers', {})
        enabled_providers = []
        for pk, pc in providers.items():
            if pc.get('enabled', True) and pc.get('username') and pc.get('password'):
                enabled_providers.append(pc.get('name', pk))

        if enabled_providers:
            self.start_otp_monitoring()
            print(f"🔥 OTP monitoring enabled for: {', '.join(enabled_providers)}")
        else:
            print("⚠️ No OTP providers configured with credentials")

        print("🚀 Bot is running! Send /start to your bot to begin.")

        consecutive_errors = 0

        while self.running:
            try:
                updates = self.get_updates(self.last_update_id + 1)

                if updates and updates.get('ok'):
                    result = updates.get('result', [])
                    consecutive_errors = 0

                    if result:
                        logger.info(f"Received {len(result)} updates")
                        for update in result:
                            # Update last_update_id to the latest seen
                            self.last_update_id = max(self.last_update_id, update['update_id'])

                            try:
                                # Process each update
                                self.thread_pool.submit(self.process_update, update)
                            except Exception as e:
                                logger.warning(f"Thread pool error: {e}")
                                self.process_update(update)

                    now = time.time()
                    if self.users_dirty and (now - self.last_batch_save > 5):
                        self.save_users()
                        self.last_batch_save = now

                    if now - self.last_cleanup_time > 300:
                        self.periodic_cleanup()
                        self.last_cleanup_time = now
                elif updates is None:
                    consecutive_errors += 1
                    if consecutive_errors > 5:
                        logger.warning(f"Multiple consecutive errors ({consecutive_errors}), waiting...")
                        time.sleep(min(consecutive_errors * 2, 30))

            except Exception as e:
                consecutive_errors += 1
                logger.error(f"Error in polling loop: {e}")
                time.sleep(min(2 * consecutive_errors, 15))

            time.sleep(0.1)


def main_loop():
    bot = None
    crash_count = 0

    def signal_handler(sig, frame):
        logger.info(f"Signal {sig} received, shutting down...")
        if bot:
            bot.shutdown()
        sys.exit(0)

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    while True:
        try:
            bot = TelegramBot()
            crash_count = 0
            bot.run_polling()
        except KeyboardInterrupt:
            logger.info("Bot stopped by user")
            if bot:
                bot.shutdown()
            break
        except Exception as e:
            crash_count += 1
            error_text = str(e)[:500]
            logger.critical(f"Bot crashed (attempt #{crash_count}): {e}")

            if bot:
                try:
                    bot.shutdown()
                except:
                    pass

            try:
                for admin_id in ADMIN_IDS:
                    crash_text = (
                        f"🚨 *Bot Crashed!*\n\n"
                        f"💥 *Error:* `{error_text}`\n"
                        f"🔢 *Crash #{crash_count}*\n"
                        f"🕐 *Time:* {time.strftime('%Y-%m-%d %H:%M:%S')}\n\n"
                        f"🔄 Auto-restarting in {min(5 * crash_count, 30)} seconds..."
                    )
                    payload = {
                        'chat_id': admin_id,
                        'text': TelegramBot.escape_mdv2(crash_text),
                        'parse_mode': 'MarkdownV2'
                    }
                    import requests as req_lib
                    try:
                        req_lib.post(f"{API_URL}/sendMessage", json=payload, timeout=5)
                    except:
                        pass
            except Exception:
                pass

            wait_time = min(5 * crash_count, 30)
            logger.info(f"Waiting {wait_time}s before restart...")
            time.sleep(wait_time)

if __name__ == "__main__":
    main_loop()
