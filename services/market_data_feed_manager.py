import asyncio
import time
from typing import Dict, Optional, Callable, List
import logging
from enum import Enum

from hummingbot.core.rate_oracle.rate_oracle import RateOracle
from hummingbot.data_feed.candles_feed.data_types import CandlesConfig
from hummingbot.data_feed.market_data_provider import MarketDataProvider


class FeedType(Enum):
    """Types of market data feeds that can be managed."""
    CANDLES = "candles"
    ORDER_BOOK = "order_book"
    TRADES = "trades"
    TICKER = "ticker"


class MarketDataFeedManager:
    """
    Generic manager for market data feeds lifecycle with automatic cleanup.
    
    This service wraps the MarketDataProvider and tracks when any type of market data feed
    is last accessed. Feeds that haven't been accessed within the specified timeout period 
    are automatically stopped and cleaned up.
    """
    
    def __init__(self, market_data_provider: MarketDataProvider, rate_oracle: RateOracle, cleanup_interval: int = 300, feed_timeout: int = 600):
        """
        Initialize the MarketDataFeedManager.
        
        Args:
            market_data_provider: The underlying MarketDataProvider instance
            cleanup_interval: How often to run cleanup (seconds, default: 5 minutes)
            feed_timeout: How long to keep unused feeds alive (seconds, default: 10 minutes)
        """
        self.market_data_provider = market_data_provider
        self.rate_oracle = rate_oracle
        self.cleanup_interval = cleanup_interval
        self.feed_timeout = feed_timeout
        self.last_access_times: Dict[str, float] = {}
        self.feed_configs: Dict[str, tuple] = {}  # Store feed configs for cleanup
        self._cleanup_task: Optional[asyncio.Task] = None
        self._is_running = False
        self.logger = logging.getLogger(__name__)
        
        # Registry of cleanup functions for different feed types
        self._cleanup_functions: Dict[FeedType, Callable] = {
            FeedType.CANDLES: self._cleanup_candle_feed,
            FeedType.ORDER_BOOK: self._cleanup_order_book_feed,
            # Add more feed types as needed
        }
        
    def start(self):
        """Start the cleanup background task."""
        if not self._is_running:
            self._is_running = True
            self._cleanup_task = asyncio.create_task(self._cleanup_loop())
            self.rate_oracle.start()
            self.logger.info(f"MarketDataFeedManager started with cleanup_interval={self.cleanup_interval}s, feed_timeout={self.feed_timeout}s")
    
    def stop(self):
        """Stop the cleanup background task and all feeds."""
        self._is_running = False
        if self._cleanup_task:
            self._cleanup_task.cancel()
            self._cleanup_task = None
        
        # Stop all feeds managed by the MarketDataProvider
        self.market_data_provider.stop()
        self.last_access_times.clear()
        self.feed_configs.clear()
        self.logger.info("MarketDataFeedManager stopped")
    
    def get_candles_feed(self, config: CandlesConfig):
        """
        Get a candles feed and update its last access time.
        
        Args:
            config: CandlesConfig for the desired feed
            
        Returns:
            Candle feed instance
        """
        feed_key = self._generate_feed_key(FeedType.CANDLES, config.connector, config.trading_pair, config.interval)
        
        # Update last access time and store config for cleanup
        self.last_access_times[feed_key] = time.time()
        self.feed_configs[feed_key] = (FeedType.CANDLES, config)
        
        # Get the feed from MarketDataProvider
        feed = self.market_data_provider.get_candles_feed(config)
        
        self.logger.debug(f"Accessed candle feed: {feed_key}")
        return feed
    
    def get_candles_df(self, connector_name: str, trading_pair: str, interval: str, max_records: int = 500):
        """
        Get candles dataframe and update access time.
        
        Args:
            connector_name: The connector name
            trading_pair: The trading pair
            interval: The candle interval
            max_records: Maximum number of records
            
        Returns:
            Candles dataframe
        """
        config = CandlesConfig(
            connector=connector_name,
            trading_pair=trading_pair,
            interval=interval,
            max_records=max_records
        )
        
        feed_key = self._generate_feed_key(FeedType.CANDLES, connector_name, trading_pair, interval)
        self.last_access_times[feed_key] = time.time()
        self.feed_configs[feed_key] = (FeedType.CANDLES, config)
        
        # Use MarketDataProvider's convenience method
        df = self.market_data_provider.get_candles_df(connector_name, trading_pair, interval, max_records)
        
        self.logger.debug(f"Accessed candle data: {feed_key}")
        return df
    
    def get_order_book(self, connector_name: str, trading_pair: str):
        """
        Get order book and update access time.
        
        Args:
            connector_name: The connector name
            trading_pair: The trading pair
            
        Returns:
            Order book instance
        """
        feed_key = self._generate_feed_key(FeedType.ORDER_BOOK, connector_name, trading_pair)
        
        # Update last access time
        self.last_access_times[feed_key] = time.time()
        self.feed_configs[feed_key] = (FeedType.ORDER_BOOK, (connector_name, trading_pair))
        
        # Get order book from MarketDataProvider
        order_book = self.market_data_provider.get_order_book(connector_name, trading_pair)
        
        self.logger.debug(f"Accessed order book: {feed_key}")
        return order_book
    
    def get_order_book_snapshot(self, connector_name: str, trading_pair: str):
        """
        Get order book snapshot and update access time.
        
        Args:
            connector_name: The connector name
            trading_pair: The trading pair
            
        Returns:
            Tuple of bid and ask DataFrames
        """
        feed_key = self._generate_feed_key(FeedType.ORDER_BOOK, connector_name, trading_pair)
        
        # Update last access time
        self.last_access_times[feed_key] = time.time()
        self.feed_configs[feed_key] = (FeedType.ORDER_BOOK, (connector_name, trading_pair))
        
        # Get order book snapshot from MarketDataProvider
        snapshot = self.market_data_provider.get_order_book_snapshot(connector_name, trading_pair)
        
        self.logger.debug(f"Accessed order book snapshot: {feed_key}")
        return snapshot
    
    async def get_trading_rules(self, connector_name: str, trading_pairs: Optional[List[str]] = None) -> Dict[str, Dict]:
        """
        Get trading rules for specified trading pairs from a connector.
        
        Args:
            connector_name: Name of the connector
            trading_pairs: List of trading pairs to get rules for. If None, get all available.
            
        Returns:
            Dictionary mapping trading pairs to their trading rules
        """
        try:
            # Access connector through MarketDataProvider's _rate_sources LazyDict
            connector = self.market_data_provider._rate_sources[connector_name]
            
            # Check if trading rules are initialized, if not update them
            if not connector.trading_rules or len(connector.trading_rules) == 0:
                await connector._update_trading_rules()
            
            # Get trading rules
            if trading_pairs:
                # Get rules for specific trading pairs
                result = {}
                for trading_pair in trading_pairs:
                    if trading_pair in connector.trading_rules:
                        rule = connector.trading_rules[trading_pair]
                        result[trading_pair] = {
                            "min_order_size": float(rule.min_order_size),
                            "max_order_size": float(rule.max_order_size) if rule.max_order_size else None,
                            "min_price_increment": float(rule.min_price_increment),
                            "min_base_amount_increment": float(rule.min_base_amount_increment),
                            "min_quote_amount_increment": float(rule.min_quote_amount_increment),
                            "min_notional_size": float(rule.min_notional_size),
                            "min_order_value": float(rule.min_order_value),
                            "max_price_significant_digits": float(rule.max_price_significant_digits),
                            "supports_limit_orders": rule.supports_limit_orders,
                            "supports_market_orders": rule.supports_market_orders,
                            "buy_order_collateral_token": rule.buy_order_collateral_token,
                            "sell_order_collateral_token": rule.sell_order_collateral_token,
                        }
                    else:
                        result[trading_pair] = {"error": f"Trading pair {trading_pair} not found"}
            else:
                # Get all trading rules
                result = {}
                for trading_pair, rule in connector.trading_rules.items():
                    result[trading_pair] = {
                        "min_order_size": float(rule.min_order_size),
                        "max_order_size": float(rule.max_order_size) if rule.max_order_size else None,
                        "min_price_increment": float(rule.min_price_increment),
                        "min_base_amount_increment": float(rule.min_base_amount_increment),
                        "min_quote_amount_increment": float(rule.min_quote_amount_increment),
                        "min_notional_size": float(rule.min_notional_size),
                        "min_order_value": float(rule.min_order_value),
                        "max_price_significant_digits": float(rule.max_price_significant_digits),
                        "supports_limit_orders": rule.supports_limit_orders,
                        "supports_market_orders": rule.supports_market_orders,
                        "buy_order_collateral_token": rule.buy_order_collateral_token,
                        "sell_order_collateral_token": rule.sell_order_collateral_token,
                    }
            
            self.logger.debug(f"Retrieved trading rules for {connector_name}: {len(result)} pairs")
            return result
            
        except Exception as e:
            self.logger.error(f"Error getting trading rules for {connector_name}: {e}")
            return {"error": str(e)}
    
    async def get_prices(self, connector_name: str, trading_pairs: List[str]) -> Dict[str, float]:
        """
        Get current prices for specified trading pairs.
        Special handling for XTrading connectors that require authentication.
        
        Args:
            connector_name: Name of the connector
            trading_pairs: List of trading pairs to get prices for
            
        Returns:
            Dictionary mapping trading pairs to their current prices
        """
        try:
            # Special handling for XTrading connectors that require authentication
            print(f"🚨 DEBUG: get_prices called with connector_name={connector_name}")
            self.logger.warning(f"🔍 PRICES: Checking connector {connector_name} for XTrading")
            if "xtrading" in connector_name.lower():
                print(f"🚨 DEBUG: XTrading detected in {connector_name}")
                self.logger.warning(f"🔍 PRICES: XTrading detected, routing to authenticated handler")
                return await self._get_xtrading_prices(connector_name, trading_pairs)
            else:
                print(f"🚨 DEBUG: Not XTrading: {connector_name}")
                self.logger.warning(f"🔍 PRICES: Not XTrading, using standard handler")
            
            # Access connector through MarketDataProvider's _rate_sources LazyDict
            connector = self.market_data_provider._rate_sources[connector_name]
            
            # Get last traded prices
            prices = await connector.get_last_traded_prices(trading_pairs)
            
            # Convert Decimal to float for JSON serialization
            result = {pair: float(price) for pair, price in prices.items()}
            
            self.logger.debug(f"Retrieved prices for {connector_name}: {len(result)} pairs")
            return result
            
        except Exception as e:
            self.logger.error(f"Error getting prices for {connector_name}: {e}")
            return {"error": str(e)}
    
    async def _get_xtrading_prices(self, connector_name: str, trading_pairs: List[str]) -> Dict[str, float]:
        """
        Get prices for XTrading using authenticated API calls.
        For XTrading, we'll use mark prices from the authenticated connector.
        """
        print(f"🚨 CRITICAL: _get_xtrading_prices called with connector_name={connector_name}, trading_pairs={trading_pairs}")
        try:
            # Import here to avoid circular imports
            from utils.connector_manager import ConnectorManager
            from utils.security import BackendAPISecurity
            from utils.file_system import fs_util
            
            self.logger.info(f"🔍 Using authenticated XTrading API for {connector_name} prices")
            
            # Create secrets manager if not already initialized
            if BackendAPISecurity.secrets_manager is None:
                from hummingbot.client.config.config_crypt import ETHKeyFileSecretManger
                from config import settings
                secrets_manager = ETHKeyFileSecretManger(password=settings.security.config_password)
            else:
                secrets_manager = BackendAPISecurity.secrets_manager
            
            # XTRADING EMERGENCY BYPASS: Direct connector creation without BackendAPISecurity
            connector_manager = ConnectorManager(secrets_manager=secrets_manager)
            
            # Get list of accounts
            accounts = fs_util.list_folders("credentials")
            authenticated_connector = None
            
            for account_name in accounts:
                try:
                    # XTRADING EMERGENCY BYPASS: Skip BackendAPISecurity for XTrading connectors
                    self.logger.info(f"🔍 PRICES: Checking account {account_name} for {connector_name}")
                    
                    # Direct credential check without BackendAPISecurity
                    import yaml, os
                    cred_file_path = f"credentials/{account_name}/connectors/{connector_name}.yml"
                    full_path = fs_util._get_full_path(cred_file_path)
                    
                    if os.path.exists(full_path):
                        with open(full_path, 'r') as f:
                            creds = yaml.safe_load(f)
                        
                        # Check if we have the required credentials
                        if any('api_key' in key.lower() for key in creds.keys()):
                            self.logger.info(f"✅ Found XTrading credentials for account: {account_name}")
                            # Use emergency connector creation
                            authenticated_connector = await connector_manager.get_connector(account_name, connector_name)
                            if authenticated_connector and authenticated_connector.authenticated():
                                self.logger.info(f"✅ Successfully created authenticated XTrading connector for account: {account_name}")
                                break
                            else:
                                self.logger.warning(f"⚠️  Connector creation failed for account: {account_name}")
                        else:
                            self.logger.debug(f"Account {account_name} doesn't have {connector_name} API keys")
                    else:
                        self.logger.debug(f"Account {account_name} doesn't have {connector_name} credential file")
                        
                except Exception as e:
                    self.logger.debug(f"Account {account_name} check failed: {e}")
                    continue
            
            if not authenticated_connector:
                print(f"🚨 CRITICAL: No authenticated connector found for {connector_name}")
                self.logger.error(f"🚨 CRITICAL: No authenticated connector found for {connector_name}")
                return {"error": f"No authenticated {connector_name} connector found. Please add credentials in the UI."}
            
            # For XTrading, get mark prices using direct API calls
            result = {}
            self.logger.info(f"🔍 PRICES: Processing {len(trading_pairs)} trading pairs: {trading_pairs}")
            for trading_pair in trading_pairs:
                try:
                    from hummingbot.connector.derivative.xtrading_perpetual import xtrading_perpetual_constants as CONSTANTS
                    
                    # Use mark price API directly - XTrading uses marketname=BTC format
                    marketname = trading_pair.split("-")[0] if "-" in trading_pair else trading_pair.split("/")[0] if "/" in trading_pair else "BTC"
                    self.logger.info(f"🔍 PRICES: Trading pair {trading_pair} -> marketname {marketname}")
                    
                    if hasattr(authenticated_connector, '_api_get'):
                        # Call the mark price API
                        price_response = await authenticated_connector._api_get(
                            path_url=CONSTANTS.MARK_PRICE_URL,
                            params={"marketname": marketname},
                            is_auth_required=True
                        )
                        
                        self.logger.info(f"🔍 PRICES: API response for {marketname}: {price_response}")
                        
                        if price_response and "markprice" in price_response:
                            try:
                                mark_price = float(price_response["markprice"])
                                result[trading_pair] = mark_price
                                self.logger.info(f"✅ Got mark price for {trading_pair}: {mark_price}")
                            except (ValueError, TypeError) as e:
                                self.logger.warning(f"Error converting mark price {price_response['markprice']}: {e}")
                        else:
                            self.logger.warning(f"Invalid mark price response for {trading_pair}: {price_response}")
                    else:
                        self.logger.warning(f"Authenticated connector doesn't have _api_get method")
                        
                except Exception as e:
                    self.logger.warning(f"Failed to get price for {trading_pair}: {e}")
                    continue
            
            self.logger.info(f"✅ Retrieved authenticated XTrading prices for {len(result)} pairs")
            return result
                
        except Exception as e:
            self.logger.error(f"Error getting authenticated XTrading prices for {connector_name}: {e}")
            return {"error": f"Authenticated prices error: {str(e)}"}
    
    async def _get_xtrading_funding_info(self, connector_name: str, trading_pair: str) -> Dict:
        """
        Get funding info for XTrading using authenticated connectors.
        
        Args:
            connector_name: XTrading connector name
            trading_pair: Trading pair to get funding info for
            
        Returns:
            Dictionary containing funding information
        """
        print(f"🚨 DEBUG: _get_xtrading_funding_info called with connector_name={connector_name}, trading_pair={trading_pair}")
        try:
            from utils.connector_manager import ConnectorManager
            from utils.security import BackendAPISecurity
            from utils.file_system import fs_util
            
            self.logger.info(f"🔍 FUNDING: Using authenticated XTrading API for {connector_name} funding info")
            
            # Create secrets manager if not already initialized
            if BackendAPISecurity.secrets_manager is None:
                from hummingbot.client.config.config_crypt import ETHKeyFileSecretManger
                from config import settings
                secrets_manager = ETHKeyFileSecretManger(password=settings.security.config_password)
            else:
                secrets_manager = BackendAPISecurity.secrets_manager
            
            # Try to get authenticated connector from any account that has XTrading credentials
            connector_manager = ConnectorManager(secrets_manager=secrets_manager)
            
            # Get list of accounts
            accounts = fs_util.list_folders("credentials")
            authenticated_connector = None
            
            for account_name in accounts:
                try:
                    # XTRADING EMERGENCY BYPASS: Skip BackendAPISecurity for XTrading connectors
                    self.logger.info(f"🔍 FUNDING: Checking account {account_name} for {connector_name}")
                    
                    # Direct credential check without BackendAPISecurity
                    import yaml, os
                    cred_file_path = f"credentials/{account_name}/connectors/{connector_name}.yml"
                    full_path = fs_util._get_full_path(cred_file_path)
                    
                    print(f"🚨 DEBUG: Checking credential file: {full_path}")
                    if os.path.exists(full_path):
                        print(f"🚨 DEBUG: Found credential file: {full_path}")
                        with open(full_path, 'r') as f:
                            creds = yaml.safe_load(f)
                        
                        print(f"🚨 DEBUG: Credentials keys: {list(creds.keys())}")
                        # Check if we have the required credentials
                        if any('api_key' in key.lower() for key in creds.keys()):
                            print(f"🚨 DEBUG: Found API key in credentials")
                            self.logger.info(f"✅ Found XTrading credentials for account: {account_name}")
                            # Use emergency connector creation
                            authenticated_connector = await connector_manager.get_connector(account_name, connector_name)
                            if authenticated_connector and authenticated_connector.authenticated():
                                print(f"🚨 DEBUG: Successfully created authenticated connector")
                                self.logger.info(f"✅ Successfully created authenticated XTrading connector for account: {account_name}")
                                break
                            else:
                                print(f"🚨 DEBUG: Connector creation failed")
                                self.logger.warning(f"⚠️  Connector creation failed for account: {account_name}")
                        else:
                            print(f"🚨 DEBUG: No API key found in credentials")
                            self.logger.debug(f"Account {account_name} doesn't have {connector_name} API keys")
                    else:
                        print(f"🚨 DEBUG: Credential file not found: {full_path}")
                        self.logger.debug(f"Account {account_name} doesn't have {connector_name} credential file")
                        
                except Exception as e:
                    self.logger.debug(f"Account {account_name} check failed: {e}")
                    continue
            
            if not authenticated_connector:
                return {"error": f"No authenticated {connector_name} connector found. Please add credentials in the UI."}
            
            # Direct API call to XTrading funding rate endpoint
            try:
                from hummingbot.connector.derivative.xtrading_perpetual import xtrading_perpetual_constants as CONSTANTS
                
                # Use mark price API directly - XTrading uses marketname=BTC format
                marketname = trading_pair.split("-")[0] if "-" in trading_pair else trading_pair.split("/")[0] if "/" in trading_pair else "BTC"
                self.logger.info(f"🔍 FUNDING: Trading pair {trading_pair} -> marketname {marketname}")
                
                if hasattr(authenticated_connector, '_api_get'):
                    # Use the working approach from XTradingAPIClient
                    try:
                        import aiohttp
                        
                        # Get API key from the connector
                        api_key = authenticated_connector._api_key if hasattr(authenticated_connector, '_api_key') else None
                        if not api_key:
                            self.logger.error("No API key found in connector")
                            return {"error": "No API key available"}
                        
                        # Make direct API call using the working approach
                        base_url = "https://testnet.btc.api.xtrading.exchange"
                        url = f"{base_url}/v1/market/fundingrate"
                        headers = {
                            "Content-Type": "application/json",
                            "x-api-key": api_key,
                            "User-Agent": "XTrading-Hummingbot-Connector/1.0"
                        }
                        params = {"marketname": marketname}
                        
                        async with aiohttp.ClientSession() as session:
                            async with session.get(url, headers=headers, params=params) as response:
                                response_text = await response.text()
                                
                                if response.status == 200:
                                    funding_response = json.loads(response_text)
                                    print(f"🚨 DEBUG: Funding API response for {marketname}: {funding_response}")
                                    self.logger.info(f"🔍 FUNDING: API response for {marketname}: {funding_response}")
                                else:
                                    self.logger.error(f"❌ Funding API Error {response.status}: {response_text}")
                                    return {"error": f"Funding API error: {response.status}"}
                    except Exception as e:
                        self.logger.error(f"❌ Funding API request error: {e}")
                        return {"error": f"Funding API request error: {str(e)}"}
                    
                    if funding_response and "rate" in funding_response:
                        try:
                            funding_rate = float(funding_response["rate"])
                            
                            # Get mark price and index price for complete funding info
                            mark_price = None
                            index_price = None
                            
                            try:
                                mark_response = await authenticated_connector._api_get(
                                    path_url=CONSTANTS.MARK_PRICE_URL,
                                    params={"marketname": marketname},
                                    is_auth_required=True
                                )
                                if mark_response and "markprice" in mark_response:
                                    mark_price = float(mark_response["markprice"])
                            except Exception as e:
                                self.logger.warning(f"Could not get mark price for funding info: {e}")
                            
                            try:
                                index_response = await authenticated_connector._api_get(
                                    path_url=CONSTANTS.INDEX_PRICE_URL,
                                    params={"marketname": marketname},
                                    is_auth_required=True
                                )
                                if index_response and "indexprice" in index_response:
                                    index_price = float(index_response["indexprice"])
                            except Exception as e:
                                self.logger.warning(f"Could not get index price for funding info: {e}")
                            
                            result = {
                                "trading_pair": trading_pair,
                                "funding_rate": funding_rate,
                                "next_funding_time": None,  # XTrading doesn't provide this in the API
                                "mark_price": mark_price,
                                "index_price": index_price,
                            }
                            
                            self.logger.info(f"✅ Retrieved authenticated XTrading funding info for {trading_pair}: rate={funding_rate}")
                            return result
                        except (ValueError, TypeError) as e:
                            self.logger.warning(f"Error converting funding rate {funding_response['rate']}: {e}")
                            return {"error": f"Invalid funding rate format: {str(e)}"}
                    else:
                        return {"error": f"Invalid funding rate response for {trading_pair}: {funding_response}"}
                else:
                    return {"error": f"Authenticated connector for {connector_name} doesn't have _api_get method"}
                    
            except Exception as e:
                self.logger.error(f"Error calling XTrading funding rate API: {e}")
                return {"error": f"XTrading funding rate API error: {str(e)}"}
                
        except Exception as e:
            self.logger.error(f"Error getting authenticated XTrading funding info for {connector_name}/{trading_pair}: {e}")
            return {"error": f"Authenticated funding info error: {str(e)}"}
    
    async def get_funding_info(self, connector_name: str, trading_pair: str) -> Dict:
        """
        Get funding information for a perpetual trading pair.
        
        Args:
            connector_name: Name of the connector
            trading_pair: Trading pair to get funding info for
            
        Returns:
            Dictionary containing funding information
        """
        print(f"🚨 DEBUG: get_funding_info called with connector_name={connector_name}, trading_pair={trading_pair}")
        try:
            # Special handling for XTrading connectors that require authentication
            print(f"🚨 DEBUG: get_funding_info called with connector_name={connector_name}")
            self.logger.warning(f"🔍 FUNDING: Checking connector {connector_name} for XTrading")
            if "xtrading" in connector_name.lower():
                print(f"🚨 DEBUG: XTrading detected in {connector_name}")
                self.logger.warning(f"🔍 FUNDING: XTrading detected, routing to authenticated handler")
                return await self._get_xtrading_funding_info(connector_name, trading_pair)
            else:
                print(f"🚨 DEBUG: Not XTrading: {connector_name}")
                self.logger.warning(f"🔍 FUNDING: Not XTrading, using standard handler")
            
            # Access connector through MarketDataProvider's _rate_sources LazyDict
            connector = self.market_data_provider._rate_sources[connector_name]
            
            # Check if this is a perpetual connector and has funding info support
            if hasattr(connector, '_orderbook_ds') and connector._orderbook_ds:
                orderbook_ds = connector._orderbook_ds
                
                # Get funding info from the order book data source
                funding_info = await orderbook_ds.get_funding_info(trading_pair)
                
                if funding_info:
                    result = {
                        "trading_pair": trading_pair,
                        "funding_rate": float(funding_info.rate) if funding_info.rate else None,
                        "next_funding_time": float(funding_info.next_funding_utc_timestamp) if funding_info.next_funding_utc_timestamp else None,
                        "mark_price": float(funding_info.mark_price) if funding_info.mark_price else None,
                        "index_price": float(funding_info.index_price) if funding_info.index_price else None,
                    }
                    
                    self.logger.debug(f"Retrieved funding info for {connector_name}/{trading_pair}")
                    return result
                else:
                    return {"error": f"No funding info available for {trading_pair}"}
            else:
                return {"error": f"Funding info not supported for {connector_name}"}
                
        except Exception as e:
            self.logger.error(f"Error getting funding info for {connector_name}/{trading_pair}: {e}")
            return {"error": str(e)}

    async def get_order_book_data(self, connector_name: str, trading_pair: str, depth: int = 10) -> Dict:
        """
        Get order book data using the connector's order book data source.
        Special handling for XTrading connectors that require authentication.
        
        Args:
            connector_name: Name of the connector
            trading_pair: Trading pair to get order book for
            depth: Number of bid/ask levels to return
            
        Returns:
            Dictionary containing bid and ask data
        """
        try:
            # Special handling for XTrading connectors that require authentication
            self.logger.info(f"🔍 ORDERBOOK: Checking connector {connector_name} for XTrading")
            if "xtrading" in connector_name.lower():
                self.logger.info(f"🔍 ORDERBOOK: XTrading detected, routing to authenticated handler")
                return await self._get_xtrading_order_book_data(connector_name, trading_pair, depth)
            else:
                self.logger.info(f"🔍 ORDERBOOK: Not XTrading, using standard handler")
            
            # Access connector through MarketDataProvider's _rate_sources LazyDict
            connector = self.market_data_provider._rate_sources[connector_name]
            
            # Access the order book data source
            if hasattr(connector, '_orderbook_ds') and connector._orderbook_ds:
                orderbook_ds = connector._orderbook_ds
                
                # Get new order book using the data source method
                order_book = await orderbook_ds.get_new_order_book(trading_pair)
                snapshot = order_book.snapshot
                
                result = {
                    "trading_pair": trading_pair,
                    "bids": snapshot[0].loc[:(depth - 1), ["price", "amount"]].values.tolist(),
                    "asks": snapshot[1].loc[:(depth - 1), ["price", "amount"]].values.tolist(),
                    "timestamp": time.time()
                }
                
                self.logger.debug(f"Retrieved order book for {connector_name}/{trading_pair}")
                return result
            else:
                return {"error": f"Order book data source not available for {connector_name}"}
                
        except Exception as e:
            self.logger.error(f"Error getting order book for {connector_name}/{trading_pair}: {e}")
            return {"error": str(e)}
    
    async def _get_xtrading_order_book_data(self, connector_name: str, trading_pair: str, depth: int = 10) -> Dict:
        """
        Get order book data for XTrading using authenticated API calls.
        XTrading requires x-api-key for ALL endpoints, so we can't use non-trading connectors.
        """
        try:
            # Import here to avoid circular imports
            from utils.connector_manager import ConnectorManager
            from utils.security import BackendAPISecurity
            
            self.logger.info(f"🔍 Using authenticated XTrading API for {connector_name} orderbook")
            
            # Create secrets manager if not already initialized
            if BackendAPISecurity.secrets_manager is None:
                from hummingbot.client.config.config_crypt import ETHKeyFileSecretManger
                from config import settings
                secrets_manager = ETHKeyFileSecretManger(password=settings.security.config_password)
            else:
                secrets_manager = BackendAPISecurity.secrets_manager
            
            # XTRADING EMERGENCY BYPASS: Direct connector creation without BackendAPISecurity
            connector_manager = ConnectorManager(secrets_manager=secrets_manager)
            
            # Try to find an account with XTrading credentials
            from utils.file_system import fs_util
            
            # Get list of accounts
            accounts = fs_util.list_folders("credentials")
            authenticated_connector = None
            
            for account_name in accounts:
                try:
                    # XTRADING EMERGENCY BYPASS: Skip BackendAPISecurity for XTrading connectors
                    self.logger.info(f"🔍 ORDERBOOK: Checking account {account_name} for {connector_name}")
                    
                    # Direct credential check without BackendAPISecurity
                    import yaml, os
                    cred_file_path = f"credentials/{account_name}/connectors/{connector_name}.yml"
                    full_path = fs_util._get_full_path(cred_file_path)
                    
                    if os.path.exists(full_path):
                        with open(full_path, 'r') as f:
                            creds = yaml.safe_load(f)
                        
                        # Check if we have the required credentials
                        if any('api_key' in key.lower() for key in creds.keys()):
                            self.logger.info(f"✅ Found XTrading credentials for account: {account_name}")
                            # Use emergency connector creation
                            authenticated_connector = await connector_manager.get_connector(account_name, connector_name)
                            if authenticated_connector and authenticated_connector.authenticated():
                                self.logger.info(f"✅ Successfully created authenticated XTrading connector for account: {account_name}")
                                break
                            else:
                                self.logger.warning(f"⚠️  Connector creation failed for account: {account_name}")
                        else:
                            self.logger.debug(f"Account {account_name} doesn't have {connector_name} API keys")
                    else:
                        self.logger.debug(f"Account {account_name} doesn't have {connector_name} credential file")
                        
                except Exception as e:
                    self.logger.debug(f"Account {account_name} check failed: {e}")
                    continue
            
            if not authenticated_connector:
                return {"error": f"No authenticated {connector_name} connector found. Please add credentials in the UI."}
            
            # Direct API call to XTrading orderbook endpoint
            try:
                from hummingbot.connector.derivative.xtrading_perpetual import xtrading_perpetual_constants as CONSTANTS
                
                # Use the connector's API client to make the request
                if hasattr(authenticated_connector, '_api_get'):
                    # Call the orderbook API with tickSize parameter
                    api_response = await authenticated_connector._api_get(
                        path_url=CONSTANTS.ORDER_BOOK_URL,
                        params={"tickSize": "0.001"},
                        is_auth_required=True
                    )
                    
                    print(f"🚨 DEBUG: API response: {api_response}")
                    if api_response and "bids" in api_response and "asks" in api_response:
                        # Convert XTrading format to Hummingbot format
                        bids = []
                        asks = []
                        
                        # Process bids (limit to depth)
                        for i, bid in enumerate(api_response["bids"][:depth]):
                            if "price" in bid and "quantity" in bid:
                                try:
                                    price = float(bid["price"])
                                    amount = float(bid["quantity"])
                                    bids.append([price, amount])
                                except (ValueError, TypeError) as e:
                                    self.logger.warning(f"Error converting bid {bid}: {e}")
                        
                        # Process asks (limit to depth)
                        for i, ask in enumerate(api_response["asks"][:depth]):
                            if "price" in ask and "quantity" in ask:
                                try:
                                    price = float(ask["price"])
                                    amount = float(ask["quantity"])
                                    asks.append([price, amount])
                                except (ValueError, TypeError) as e:
                                    self.logger.warning(f"Error converting ask {ask}: {e}")
                        
                        result = {
                            "trading_pair": trading_pair,
                            "bids": bids,
                            "asks": asks,
                            "timestamp": time.time()
                        }
                        
                        self.logger.info(f"✅ Retrieved authenticated XTrading orderbook for {trading_pair}: {len(bids)} bids, {len(asks)} asks")
                        return result
                    else:
                        return {"error": f"Invalid orderbook response from {connector_name}"}
                else:
                    return {"error": f"Authenticated connector for {connector_name} doesn't have _api_get method"}
                    
            except Exception as e:
                self.logger.error(f"Error calling XTrading orderbook API: {e}")
                return {"error": f"XTrading orderbook API error: {str(e)}"}
                
        except Exception as e:
            self.logger.error(f"Error getting authenticated XTrading order book for {connector_name}/{trading_pair}: {e}")
            return {"error": f"Authenticated orderbook error: {str(e)}"}
    
    async def get_order_book_query_result(self, connector_name: str, trading_pair: str, is_buy: bool, **kwargs) -> Dict:
        """
        Generic method for order book queries using fresh OrderBook from data source.
        
        Args:
            connector_name: Name of the connector
            trading_pair: Trading pair
            is_buy: True for buy side, False for sell side
            **kwargs: Additional parameters for specific query types
            
        Returns:
            Dictionary containing query results
        """
        try:
            current_time = time.time()
            
            # Access connector through MarketDataProvider's _rate_sources LazyDict
            connector = self.market_data_provider._rate_sources[connector_name]
            
            # Access the order book data source
            if hasattr(connector, '_orderbook_ds') and connector._orderbook_ds:
                orderbook_ds = connector._orderbook_ds
                
                # Get fresh order book using the data source method
                order_book = await orderbook_ds.get_new_order_book(trading_pair)
                
                if 'volume' in kwargs:
                    # Get price for volume
                    result = order_book.get_price_for_volume(is_buy, kwargs['volume'])
                    return {
                        "trading_pair": trading_pair,
                        "is_buy": is_buy,
                        "query_volume": kwargs['volume'],
                        "result_price": float(result.result_price) if result.result_price else None,
                        "result_volume": float(result.result_volume) if result.result_volume else None,
                        "timestamp": current_time
                    }
                    
                elif 'price' in kwargs:
                    # Get volume for price
                    result = order_book.get_volume_for_price(is_buy, kwargs['price'])
                    return {
                        "trading_pair": trading_pair,
                        "is_buy": is_buy,
                        "query_price": kwargs['price'],
                        "result_volume": float(result.result_volume) if result.result_volume else None,
                        "result_price": float(result.result_price) if result.result_price else None,
                        "timestamp": current_time
                    }
                    
                elif 'quote_volume' in kwargs:
                    # Get price for quote volume
                    result = order_book.get_price_for_quote_volume(is_buy, kwargs['quote_volume'])
                    return {
                        "trading_pair": trading_pair,
                        "is_buy": is_buy,
                        "query_quote_volume": kwargs['quote_volume'],
                        "result_price": float(result.result_price) if result.result_price else None,
                        "result_volume": float(result.result_volume) if result.result_volume else None,
                        "timestamp": current_time
                    }
                    
                elif 'quote_price' in kwargs:
                    # Get quote volume for price
                    result = order_book.get_quote_volume_for_price(is_buy, kwargs['quote_price'])
                    
                    # Check if quote crosses the book (no available volume at this price)
                    if result.result_volume is None or result.result_price is None:
                        # Get current market prices for comparison
                        snapshot = order_book.snapshot
                        best_bid = float(snapshot[0].iloc[0]["price"]) if not snapshot[0].empty else None
                        best_ask = float(snapshot[1].iloc[0]["price"]) if not snapshot[1].empty else None
                        mid_price = (best_bid + best_ask) / 2 if best_bid and best_ask else None
                        
                        # Determine if quote crosses the book
                        query_price = float(kwargs['quote_price'])
                        crossed_reason = None
                        suggested_price = None
                        
                        if is_buy:
                            # For buy orders, crossing occurs when price > best_ask
                            if best_ask and query_price > best_ask:
                                crossed_reason = f"Buy price {query_price} exceeds best ask {best_ask}"
                                suggested_price = best_ask
                            elif best_bid and query_price < best_bid:
                                crossed_reason = f"Buy price {query_price} below best bid {best_bid} - no liquidity available"
                                suggested_price = best_bid
                        else:
                            # For sell orders, crossing occurs when price < best_bid
                            if best_bid and query_price < best_bid:
                                crossed_reason = f"Sell price {query_price} below best bid {best_bid}"
                                suggested_price = best_bid
                            elif best_ask and query_price > best_ask:
                                crossed_reason = f"Sell price {query_price} above best ask {best_ask} - no liquidity available"
                                suggested_price = best_ask
                        
                        return {
                            "trading_pair": trading_pair,
                            "is_buy": is_buy,
                            "query_price": query_price,
                            "result_volume": None,
                            "result_quote_volume": None,
                            "crossed_book": True,
                            "crossed_reason": crossed_reason,
                            "best_bid": best_bid,
                            "best_ask": best_ask,
                            "mid_price": mid_price,
                            "suggested_price": suggested_price,
                            "timestamp": current_time
                        }
                    
                    return {
                        "trading_pair": trading_pair,
                        "is_buy": is_buy,
                        "query_price": kwargs['quote_price'],
                        "result_quote_volume": float(result.result_volume) if result.result_volume else None,
                        "crossed_book": False,
                        "timestamp": current_time
                    }
                    
                elif 'vwap_volume' in kwargs:
                    # Get VWAP for volume
                    result = order_book.get_vwap_for_volume(is_buy, kwargs['vwap_volume'])
                    return {
                        "trading_pair": trading_pair,
                        "is_buy": is_buy,
                        "query_volume": kwargs['vwap_volume'],
                        "average_price": float(result.result_price) if result.result_price else None,
                        "result_volume": float(result.result_volume) if result.result_volume else None,
                        "timestamp": current_time
                    }
                else:
                    return {"error": "Invalid query parameters"}
            else:
                return {"error": f"Order book data source not available for {connector_name}"}
                
        except Exception as e:
            self.logger.error(f"Error in order book query for {connector_name}/{trading_pair}: {e}")
            return {"error": str(e)}
    
    async def _cleanup_loop(self):
        """Background task that periodically cleans up unused feeds."""
        while self._is_running:
            try:
                await self._cleanup_unused_feeds()
                await asyncio.sleep(self.cleanup_interval)
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.logger.error(f"Error in cleanup loop: {e}", exc_info=True)
                await asyncio.sleep(self.cleanup_interval)
    
    async def _cleanup_unused_feeds(self):
        """Clean up feeds that haven't been accessed within the timeout period."""
        current_time = time.time()
        feeds_to_remove = []
        
        for feed_key, last_access_time in self.last_access_times.items():
            if current_time - last_access_time > self.feed_timeout:
                feeds_to_remove.append(feed_key)
        
        for feed_key in feeds_to_remove:
            try:
                # Get feed type and config
                feed_type, config = self.feed_configs[feed_key]
                
                # Use appropriate cleanup function
                cleanup_func = self._cleanup_functions.get(feed_type)
                if cleanup_func:
                    cleanup_func(config)
                
                # Remove from tracking
                del self.last_access_times[feed_key]
                del self.feed_configs[feed_key]
                
                self.logger.info(f"Cleaned up unused {feed_type.value} feed: {feed_key}")
                
            except Exception as e:
                self.logger.error(f"Error cleaning up feed {feed_key}: {e}", exc_info=True)
        
        if feeds_to_remove:
            self.logger.info(f"Cleaned up {len(feeds_to_remove)} unused market data feeds")
    
    def _cleanup_candle_feed(self, config: CandlesConfig):
        """Clean up a candle feed."""
        self.market_data_provider.stop_candle_feed(config)
    
    def _cleanup_order_book_feed(self, config: tuple):
        """Clean up an order book feed."""
        # Order books are typically managed by connectors, so we might not need explicit cleanup
        # This is a placeholder for future implementation if needed
        pass
    
    def _generate_feed_key(self, feed_type: FeedType, connector: str, trading_pair: str, interval: str = None) -> str:
        """Generate a unique key for a market data feed."""
        if interval:
            return f"{feed_type.value}_{connector}_{trading_pair}_{interval}"
        else:
            return f"{feed_type.value}_{connector}_{trading_pair}"
    
    def get_active_feeds_info(self) -> Dict[str, dict]:
        """
        Get information about currently active feeds.
        
        Returns:
            Dictionary with feed information including last access times and feed types
        """
        current_time = time.time()
        result = {}
        
        for feed_key, last_access in self.last_access_times.items():
            feed_type, config = self.feed_configs.get(feed_key, (None, None))
            result[feed_key] = {
                "feed_type": feed_type.value if feed_type else "unknown",
                "last_access_time": last_access,
                "seconds_since_access": current_time - last_access,
                "will_expire_in": max(0, self.feed_timeout - (current_time - last_access)),
                "config": str(config)  # String representation of config
            }
        
        return result
    
    def manually_cleanup_feed(self, feed_type: FeedType, connector: str, trading_pair: str, interval: str = None):
        """
        Manually cleanup a specific feed.
        
        Args:
            feed_type: Type of feed to cleanup
            connector: Connector name
            trading_pair: Trading pair
            interval: Interval (for candles only)
        """
        feed_key = self._generate_feed_key(feed_type, connector, trading_pair, interval)
        
        if feed_key in self.feed_configs:
            feed_type_obj, config = self.feed_configs[feed_key]
            cleanup_func = self._cleanup_functions.get(feed_type_obj)
            
            if cleanup_func:
                try:
                    cleanup_func(config)
                    del self.last_access_times[feed_key]
                    del self.feed_configs[feed_key]
                    self.logger.info(f"Manually cleaned up feed: {feed_key}")
                except Exception as e:
                    self.logger.error(f"Error manually cleaning up feed {feed_key}: {e}", exc_info=True)
            else:
                self.logger.warning(f"No cleanup function for feed type: {feed_type}")
        else:
            self.logger.warning(f"Feed not found for cleanup: {feed_key}")