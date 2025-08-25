"""
Complete XTrading Integration Service
Based on working test patterns from test_*.py files
Implements Bearer token authentication, order placement, and data retrieval
"""

import asyncio
import aiohttp
import json
import ssl
import time
from datetime import datetime
from decimal import Decimal
from typing import Dict, List, Optional, Any
from dataclasses import dataclass

# Core data classes (always available)
@dataclass
class TransactionResult:
    """Result of a blockchain transaction"""
    success: bool
    tx_hash: Optional[str] = None
    block_number: Optional[int] = None
    gas_used: Optional[int] = None
    error: Optional[str] = None

@dataclass
class OrderParams:
    """Parameters for placing an order"""
    is_buy: bool
    amount_btc: str  # BTC amount (e.g., "0.005")
    price_usd: str   # USD price (e.g., "83500")

# Web3 and account imports (conditional)
try:
    from eth_account import Account
    from eth_account.messages import encode_defunct
    ETH_ACCOUNT_AVAILABLE = True
except ImportError:
    ETH_ACCOUNT_AVAILABLE = False
    print("⚠️  eth_account not available in container, using mock authentication")

try:
    from web3 import Web3
    from web3.contract import Contract
    from web3.exceptions import TransactionNotFound
    from eth_account import Account
    from eth_account.signers.local import LocalAccount
    from eth_utils import to_checksum_address, to_wei, from_wei
    from eth_abi import encode
    XTRADING_CONTRACTS_AVAILABLE = True
    print("✅ Web3 dependencies loaded")
except ImportError as e:
    XTRADING_CONTRACTS_AVAILABLE = False
    print(f"⚠️  Web3 dependencies not available: {e}")

class XTradingIntegration:
    """Complete XTrading integration with Bearer token auth and direct API calls"""
    
    # Smart contract constants
    ORDER_BOOK_ADDRESS = "0x415276dB5faaBB9518B48c7424C5Ec1D62125667"
    CHAIN_ID = 84532
    RPC_URL = "https://sepolia.base.org"
    ORDER_BOOK_ABI = [
        {
            "inputs": [{"internalType": "bytes", "name": "_orderData", "type": "bytes"}],
            "name": "addMakerOrder",
            "outputs": [{"internalType": "uint256", "name": "", "type": "uint256"}],
            "stateMutability": "nonpayable",
            "type": "function"
        }
    ]
    
    def __init__(self):
        # XTrading API configuration
        self.base_url = "https://testnet.btc.api.xtrading.exchange"
        self.api_key = "yrj6NfJp5U4LrJrPTU"
        # Private key will be provided when needed from account credentials
        self.private_key = None
        
        # Authentication - will be set when private key is provided
        self.account = None
        self.wallet_address = None
        self.bearer_token = None
        self.session = None
        
        # Smart contract initialization - will be done when private key is available
        self.w3 = None
        self.order_book_contract = None
        self._smart_contracts_initialized = False
        
        # Setup SSL context
        self.ssl_context = ssl.create_default_context()
        self.ssl_context.check_hostname = False
        self.ssl_context.verify_mode = ssl.CERT_NONE
    
    def init_account_from_private_key(self, private_key: str):
        """Initialize account and wallet address from private key"""
        if ETH_ACCOUNT_AVAILABLE and private_key:
            self.private_key = private_key
            self.account = Account.from_key(private_key)
            self.wallet_address = self.account.address
            print(f"✅ Account initialized - Wallet: {self.wallet_address}")
        else:
            print(f"❌ Cannot initialize account - ETH_ACCOUNT_AVAILABLE: {ETH_ACCOUNT_AVAILABLE}, private_key: {bool(private_key)}")

    async def get_session(self):
        """Get or create aiohttp session with SSL context"""
        if not self.session:
            connector = aiohttp.TCPConnector(ssl=self.ssl_context)
            self.session = aiohttp.ClientSession(connector=connector)
        return self.session
    
    def btc_to_satoshis(self, btc_amount: str) -> int:
        """Convert BTC amount to satoshis (8 decimals)"""
        return int(float(btc_amount) * 1e8)
    
    def usd_to_micro_usdc(self, usd_amount: str) -> int:
        """Convert USD amount to micro-USDC (6 decimals)"""
        return int(float(usd_amount) * 1e6)
    
    def encode_order_params(self, maker: str, amount: int, limit_price: int, is_buy: bool) -> bytes:
        """Encode order parameters for XTrading addMakerOrder function"""
        return encode(
            ['address', 'uint256', 'uint256', 'bool'],
            [to_checksum_address(maker), amount, limit_price, is_buy]
        )
    
    def get_current_gas_price(self) -> int:
        """Get current gas price with small buffer"""
        try:
            gas_price = self.w3.eth.gas_price
            return int(gas_price * 1.1)  # 10% buffer
        except Exception:
            return to_wei(0.1, 'gwei')  # Default 0.1 gwei
    
    def get_nonce(self) -> int:
        """Get current nonce for account"""
        return self.w3.eth.get_transaction_count(self.wallet_address)
    
    async def wait_for_transaction(self, tx_hash: str, timeout: int = 120) -> TransactionResult:
        """Wait for transaction confirmation"""
        try:
            start_time = time.time()
            while time.time() - start_time < timeout:
                try:
                    receipt = self.w3.eth.get_transaction_receipt(tx_hash)
                    if receipt.status == 1:  # Success
                        return TransactionResult(
                            success=True,
                            tx_hash=tx_hash,
                            block_number=receipt.blockNumber,
                            gas_used=receipt.gasUsed
                        )
                    else:  # Failed
                        return TransactionResult(
                            success=False,
                            tx_hash=tx_hash,
                            error="Transaction failed on-chain"
                        )
                except TransactionNotFound:
                    await asyncio.sleep(2)
                    continue
            
            # Timeout
            return TransactionResult(
                success=False,
                tx_hash=tx_hash,
                error=f"Transaction timeout after {timeout} seconds"
            )
        except Exception as e:
            return TransactionResult(
                success=False,
                tx_hash=tx_hash,
                error=f"Error waiting for transaction: {e}"
            )
    

    
    async def generate_bearer_token(self):
        """Generate Bearer token using the exact 3-step pattern from test files"""
        try:
            print(f"🔐 Starting Bearer token generation...")
            print(f"   ETH_ACCOUNT_AVAILABLE: {ETH_ACCOUNT_AVAILABLE}")
            
            # Initialize account if not already done
            if not self.wallet_address and self.private_key:
                self.init_account_from_private_key(self.private_key)
            
            print(f"   Wallet address: {self.wallet_address}")
            
            if not ETH_ACCOUNT_AVAILABLE:
                print("❌ eth_account not available, cannot generate Bearer token")
                return False
            
            if not self.wallet_address:
                print("❌ Wallet address not available, cannot generate Bearer token")
                return False
                
            session = await self.get_session()
            
            # Step 1: Get nonce
            print(f"🔑 Step 1: Getting nonce...")
            nonce_url = f"{self.base_url}/v1/auth/getNonce"
            params = {"user": self.wallet_address}
            print(f"   URL: {nonce_url}")
            print(f"   Params: {params}")
            
            async with session.get(nonce_url, params=params) as response:
                response_text = await response.text()
                print(f"   Response status: {response.status}")
                print(f"   Response text: {response_text}")
                
                if response.status != 200:
                    raise Exception(f"Failed to get nonce: HTTP {response.status} - {response_text}")
                data = await response.json()
                nonce = data["nonce"]
                print(f"   ✅ Nonce received: {nonce}")
            
            # Step 2: Sign nonce
            print(f"✍️  Step 2: Signing nonce...")
            message = encode_defunct(text=nonce)
            signature = self.account.sign_message(message)
            signature_hex = "0x" + signature.signature.hex()  # Add 0x prefix as required by XTrading
            print(f"   ✅ Signature generated: {signature_hex[:22]}...")
            
            # Step 3: Get JWT token
            print(f"🎫 Step 3: Getting JWT token...")
            token_url = f"{self.base_url}/v1/auth/getJwtToken"
            token_params = {
                "user": self.wallet_address,
                "signature": signature_hex
            }
            print(f"   URL: {token_url}")
            print(f"   Params: user={self.wallet_address}, signature={signature_hex[:22]}...")
            
            async with session.get(token_url, params=token_params) as response:
                response_text = await response.text()
                print(f"   Response status: {response.status}")
                print(f"   Response text: {response_text}")
                
                if response.status != 200:
                    raise Exception(f"Failed to get JWT token: HTTP {response.status} - {response_text}")
                data = await response.json()
                self.bearer_token = data.get("accessToken")
                print(f"   ✅ Bearer token generated: {self.bearer_token[:20] if self.bearer_token else 'None'}...")
            
            success = self.bearer_token is not None
            print(f"🎯 Bearer token generation: {'✅ SUCCESS' if success else '❌ FAILED'}")
            return success
            
        except Exception as e:
            print(f"❌ Bearer token generation failed: {e}")
            import traceback
            traceback.print_exc()
            return False
    
    async def ensure_authenticated(self):
        """Ensure we have a valid Bearer token"""
        if not self.bearer_token:
            await self.generate_bearer_token()
        return self.bearer_token is not None
    
    async def get_current_price(self):
        """Get current BTC price using mark price endpoint"""
        try:
            session = await self.get_session()
            url = f"{self.base_url}/v1/market/markprice"
            params = {"marketname": "BTC"}
            headers = {"x-api-key": self.api_key}
            
            async with session.get(url, params=params, headers=headers) as response:
                if response.status == 200:
                    data = await response.json()
                    return float(data.get("markprice", 0))
                return None
        except:
            return None
    
    async def get_order_book(self, tick_size="0.001"):
        """Get order book using the exact pattern from test files"""
        try:
            session = await self.get_session()
            url = f"{self.base_url}/v1/orderBook/publicOrderBook"
            params = {"tickSize": tick_size}
            headers = {"x-api-key": self.api_key}
            
            async with session.get(url, params=params, headers=headers) as response:
                if response.status == 200:
                    data = await response.json()
                    return data
                return None
        except:
            return None
    
    async def get_account_balances(self):
        """Get real account balances using smart contract methods"""
        try:
            if not self.private_key:
                print("❌ Private key not available for balance check")
                return {}
            
            # Initialize account if not already done
            if not self.wallet_address and self.private_key:
                self.init_account_from_private_key(self.private_key)
            
            # Import and use XTradingContracts for balance checking
            from trader_interface.xtrading_contracts import XTradingContracts
            
            # Initialize contracts
            contracts = XTradingContracts(
                private_key=self.private_key,
                testnet=True
            )
            
            # Get USDC and ETH balances from smart contracts
            usdc_balance = await contracts.get_usdc_balance(self.wallet_address)
            eth_balance = await contracts.get_eth_balance(self.wallet_address)
            
            # Get current position for BTC exposure
            position_data = await self.get_current_position()
            current_price = await self.get_current_price()
            if not current_price:
                current_price = 116250.0  # Fallback
            
            btc_quantity = 0.0
            if position_data:
                btc_quantity = float(position_data.get("quantity", 0.0))
            
            print(f"💰 Balance check - USDC: {usdc_balance}, ETH: {eth_balance}, BTC: {btc_quantity}")
            
            # Return comprehensive balance data
            return {
                "USDC": {
                    "free": float(usdc_balance),
                    "locked": 0.0,
                    "total": float(usdc_balance),
                    "price": 1.0,
                    "value": float(usdc_balance)
                },
                "ETH": {
                    "free": float(eth_balance),
                    "locked": 0.0,
                    "total": float(eth_balance),
                    "price": 1.0,  # Would need to get ETH price
                    "value": float(eth_balance)
                },
                "BTC": {
                    "free": btc_quantity,
                    "locked": 0.0,
                    "total": btc_quantity,
                    "price": current_price,
                    "value": btc_quantity * current_price
                }
            }
        except Exception as e:
            print(f"❌ Error getting real balances: {e}")
            return {}
    
    async def get_current_position(self):
        """Get current position using CurrentPosition API"""
        try:
            # Initialize account if not already done
            if not self.wallet_address and self.private_key:
                self.init_account_from_private_key(self.private_key)
            
            session = await self.get_session()
            url = f"{self.base_url}/v1/market/CurrentPosition"
            params = {
                "marketname": "BTC",
                "user": self.wallet_address
            }
            headers = {"x-api-key": self.api_key}
            
            async with session.get(url, params=params, headers=headers) as response:
                if response.status == 200:
                    data = await response.json()
                    print(f"📊 CurrentPosition API response: {data}")
                    return data
                else:
                    print(f"❌ CurrentPosition API failed: {response.status}")
                    return None
        except Exception as e:
            print(f"❌ Error getting current position: {e}")
            return None
    
    async def get_account_orders(self):
        """Get account orders using getOrderByAccount API"""
        try:
            session = await self.get_session()
            url = f"{self.base_url}/v1/market/getOrderByAccount"
            params = {"address": self.wallet_address}
            headers = {"x-api-key": self.api_key}
            
            async with session.get(url, params=params, headers=headers) as response:
                if response.status == 200:
                    data = await response.json()
                    orders = data.get("orders", [])
                    
                    # Convert from contract units to human readable
                    formatted_orders = []
                    for order in orders:
                        formatted_orders.append({
                            "id": order.get("orderId", ""),
                            "trading_pair": "BTC-USDT",
                            "side": "BUY" if order.get("side") == "Long" else "SELL",
                            "type": "LIMIT",  # XTrading orders are typically limit
                            "amount": float(order.get("amount", 0)) / 100_000_000,  # Convert from satoshis
                            "price": float(order.get("price", 0)) / 1_000_000,      # Convert from micro-USDC
                            "filled": float(order.get("filled", 0)) / 100_000_000,  # Convert from satoshis
                            "status": "OPEN" if float(order.get("filled", 0)) == 0 else "PARTIALLY_FILLED",
                            "timestamp": datetime.now().isoformat()
                        })
                    
                    return formatted_orders
                return []
        except:
            return []
    
    async def get_order_history(self):
        """Get order history (completed/cancelled orders) - placeholder for now"""
        try:
            # TODO: Implement actual order history API endpoint
            # For now, return empty as XTrading may not have a separate history endpoint
            return {"orders": []}
        except Exception as e:
            print(f"Error getting order history: {e}")
            return {"orders": []}
    
    async def get_wallet_info(self):
        """Get wallet address and other info"""
        return {
            "wallet_address": self.wallet_address,
            "api_key": self.api_key[:10] + "..." if self.api_key else "Not set",
            "base_url": self.base_url
        }
    
    async def get_account_positions(self):
        """Get account positions using real CurrentPosition API"""
        try:
            position_data = await self.get_current_position()
            current_price = await self.get_current_price()
            
            if not position_data or not current_price:
                return []
            
            # Extract real position data
            quantity = float(position_data.get("quantity", 0))
            if quantity == 0:
                return []  # No position
                
            avg_buying_price = float(position_data.get("avgBuyingPrice", 0))
            unrealized_pnl = float(position_data.get("unrealizedPnL", 0))
            realized_pnl = float(position_data.get("realizedPnL", 0))
            side = position_data.get("side", "Long")
            leverage = float(position_data.get("leverage", 1.0))
            liquidation_price = float(position_data.get("liquidationPrice", 0))
            
            return [{
                "trading_pair": "BTC-USDT",
                "side": side.upper(),
                "amount": quantity,
                "entry_price": avg_buying_price,
                "current_price": current_price,
                "unrealized_pnl": unrealized_pnl,
                "realized_pnl": realized_pnl,
                "leverage": leverage,
                "liquidation_price": liquidation_price,
                "position_value": float(position_data.get("currentPositionValue", 0))
            }]
        except:
            return []
    
    async def place_limit_order(self, side: str, amount: float, price: float):
        """Place limit order via SMART CONTRACT (direct blockchain interaction)"""
        try:
            print(f"🔄 Placing SMART CONTRACT limit order: {side} {amount} BTC @ ${price}...")
            
            # Check if smart contracts are available
            if not XTRADING_CONTRACTS_AVAILABLE:
                return {"error": "Web3 dependencies not available"}
            
            if not self.w3 or not self.order_book_contract:
                return {"error": "Smart contracts not initialized"}
            
            if not self.w3.is_connected():
                return {"error": "Web3 connection failed"}
            
            print("📋 Smart contracts ready, preparing transaction...")
            
            # Convert amounts to contract units
            amount_satoshis = self.btc_to_satoshis(str(amount))
            price_micro_usdc = self.usd_to_micro_usdc(str(price))
            is_buy = side.upper() == "BUY"
            
            print(f"📋 Order params: is_buy={is_buy}, amount_satoshis={amount_satoshis}, price_micro_usdc={price_micro_usdc}")
            
            # Encode order parameters
            order_data = self.encode_order_params(
                self.wallet_address,
                amount_satoshis,
                price_micro_usdc,
                is_buy
            )
            
            print(f"📋 Encoded order data: {order_data.hex()}")
            
            # Build transaction
            tx = self.order_book_contract.functions.addMakerOrder(
                order_data
            ).build_transaction({
                'from': self.wallet_address,
                'gas': 300000,  # Estimated gas for order placement
                'gasPrice': self.get_current_gas_price(),
                'nonce': self.get_nonce(),
                'chainId': self.CHAIN_ID,
            })
            
            print(f"📋 Transaction built: {tx}")
            
            # Sign and send transaction
            signed_tx = self.account.sign_transaction(tx)
            # Fix for different web3 versions - use .raw_transaction if rawTransaction doesn't exist
            raw_tx = getattr(signed_tx, 'rawTransaction', getattr(signed_tx, 'raw_transaction', None))
            if raw_tx is None:
                return {"error": "Failed to get raw transaction data"}
            tx_hash = self.w3.eth.send_raw_transaction(raw_tx).hex()
            
            print(f"🔗 Transaction sent: {tx_hash}")
            
            # Wait for confirmation
            result = await self.wait_for_transaction(tx_hash)
            
            if result.success:
                print(f"✅ Smart contract limit order placed successfully!")
                print(f"   Transaction Hash: {result.tx_hash}")
                print(f"   Block Number: {result.block_number}")
                print(f"   Gas Used: {result.gas_used}")
                
                return {
                    "success": True,
                    "order_id": result.tx_hash,
                    "message": f"Smart contract limit order placed: {side.upper()} {amount} BTC @ ${price}",
                    "tx_hash": result.tx_hash,
                    "block_number": result.block_number,
                    "gas_used": result.gas_used,
                    "price": str(price),
                    "amount": str(amount),
                    "side": side.upper()
                }
            else:
                print(f"❌ Smart contract limit order failed: {result.error}")
                return {"error": f"Smart contract order failed: {result.error}"}
                    
        except Exception as e:
            print(f"❌ Limit order error: {e}")
            print(f"❌ Exception type: {type(e).__name__}")
            import traceback
            print(f"❌ Traceback: {traceback.format_exc()}")
            return {"error": str(e)}
    
    async def place_market_order(self, side: str, amount: float):
        """Place market order using exact pattern from test_market_orders_real.py"""
        try:
            if not await self.ensure_authenticated():
                return {"error": "Authentication failed"}
            
            session = await self.get_session()
            is_buy = side.upper() == "BUY"
            
            print(f"🔄 Placing market order: {side} {amount} BTC...")
            
            # Use exact endpoint and format from test file
            url = f"{self.base_url}/v1/orderProcessor/executeTransaction"
            headers = {
                "Authorization": f"Bearer {self.bearer_token}",
                "Content-Type": "application/json"
            }
            # Exact format from test_market_orders_real.py - ensure amount is float
            body = {
                "amount": float(amount),
                "isBuy": is_buy
            }
            
            print(f"   URL: {url}")
            print(f"   Body: {body}")
            
            async with session.post(url, headers=headers, json=body) as response:
                response_text = await response.text()
                
                print(f"   Response status: {response.status}")
                print(f"   Response text: {response_text}")
                
                if response.status == 200:
                    try:
                        data = json.loads(response_text)
                        print(f"   ✅ Market order executed successfully")
                        return {
                            "success": True,
                            "order_id": data.get("transactionHash", "market_order"),
                            "message": f"Market {side} order executed successfully",
                            "tx_hash": data.get("transactionHash")
                        }
                    except json.JSONDecodeError:
                        print(f"   ✅ Market order executed (non-JSON response)")
                        return {
                            "success": True,
                            "order_id": "market_order_success",
                            "message": f"Market {side} order executed successfully"
                        }
                else:
                    print(f"   ❌ Market order failed")
                    
                    # Provide more specific error messages based on status code
                    if response.status == 500:
                        error_msg = "XTrading API Internal Server Error. "
                        if not is_buy:  # SELL order (short position)
                            error_msg += "This could be due to insufficient margin/balance for short position or API-side issue."
                        else:  # BUY order (long position)
                            error_msg += "This could be due to insufficient margin/balance for long position or API-side issue."
                    elif response.status == 400:
                        error_msg = f"Bad Request: {response_text}. Check order parameters."
                    elif response.status == 401:
                        error_msg = "Authentication failed. Bearer token may have expired."
                    elif response.status == 403:
                        error_msg = "Forbidden. Check account permissions and trading status."
                    else:
                        error_msg = f"HTTP {response.status}: {response_text}"
                    
                    return {"error": error_msg}
                    
        except Exception as e:
            print(f"❌ Market order error: {e}")
            return {"error": str(e)}
    
    async def place_limit_order_smart_contract(self, side: str, amount: float, price: float):
        """Place limit order via smart contract using XTradingContracts"""
        try:
            if not self.private_key:
                return {"error": "Private key not available for smart contract operations"}
            
            # Import and use XTradingContracts
            from trader_interface.xtrading_contracts import XTradingContracts, OrderParams
            
            # Initialize contracts
            contracts = XTradingContracts(
                private_key=self.private_key,
                testnet=True
            )
            
            # Create order parameters
            order_params = OrderParams(
                is_buy=(side.upper() == "BUY"),
                amount_btc=str(amount),
                price_usd=str(price)
            )
            
            print(f"🔄 Placing smart contract limit order: {side} {amount} BTC @ ${price}...")
            
            # Place order via smart contract
            result = await contracts.place_limit_order(order_params)
            
            if result.success:
                print(f"✅ Smart contract limit order placed successfully!")
                return {
                    "success": True,
                    "order_id": result.tx_hash,
                    "message": f"Smart contract limit order placed: {side.upper()} {amount} BTC @ ${price}",
                    "tx_hash": result.tx_hash,
                    "block_number": result.block_number,
                    "gas_used": result.gas_used,
                    "price": str(price),
                    "amount": str(amount),
                    "side": side.upper()
                }
            else:
                print(f"❌ Smart contract limit order failed: {result.error}")
                return {"error": f"Smart contract order failed: {result.error}"}
                
        except Exception as e:
            print(f"❌ Smart contract limit order error: {e}")
            return {"error": str(e)}
    
    async def get_funding_rate(self):
        """Get funding rate"""
        try:
            session = await self.get_session()
            url = f"{self.base_url}/v1/market/fundingrate"
            params = {"marketname": "BTC"}
            headers = {"x-api-key": self.api_key}
            
            async with session.get(url, params=params, headers=headers) as response:
                if response.status == 200:
                    data = await response.json()
                    return {
                        "funding_rate": float(data.get("rate", 0)),
                        "mark_price": await self.get_current_price() or 0,
                        "index_price": float(data.get("indexprice", 0)) if "indexprice" in data else None
                    }
                return None
        except:
            return None
    
    async def get_positions(self):
        """Get positions - alias for get_account_positions"""
        try:
            positions = await self.get_account_positions()
            if positions:
                return positions
            else:
                # Return empty positions if none found
                return {"positions": []}
        except Exception as e:
            print(f"Error getting positions: {e}")
            return {"positions": []}
    
    async def get_orders(self):
        """Get active orders using get_orders_by_account from xtrading_api_client"""
        try:
            # Initialize account if not already done
            if not self.wallet_address and self.private_key:
                self.init_account_from_private_key(self.private_key)
            
            if not self.wallet_address:
                print("❌ Wallet address not available for orders lookup")
                return []
            
            # Import and use XTradingAPIClient for orders
            from trader_interface.xtrading_api_client import XTradingAPIClient
            
            # Initialize API client
            api_client = XTradingAPIClient(
                api_key=self.api_key,
                testnet=True,
                wallet_address=self.wallet_address
            )
            
            # Get orders using the proper method
            orders_data = await api_client.get_orders_by_account(self.wallet_address)
            
            if orders_data and "orders" in orders_data:
                # Convert to expected format
                formatted_orders = []
                for order in orders_data["orders"]:
                    formatted_orders.append({
                        "id": order.get("orderId", ""),
                        "trading_pair": "BTC-USDT",
                        "side": "BUY" if order.get("side") == "Long" else "SELL",
                        "type": "LIMIT",
                        "amount": order.get("amount_btc", 0),  # Already converted
                        "price": order.get("price_usd", 0),     # Already converted
                        "filled": order.get("filled_btc", 0),   # Already converted
                        "status": "OPEN" if order.get("filled_btc", 0) == 0 else "PARTIALLY_FILLED",
                        "timestamp": datetime.now().isoformat()
                    })
                
                print(f"📋 Retrieved {len(formatted_orders)} orders")
                return formatted_orders
            else:
                print("📋 No orders found")
                return []
                
        except Exception as e:
            print(f"❌ Error getting orders: {e}")
            return []
    
    async def cleanup(self):
        """Cleanup resources"""
        if self.session:
            await self.session.close()
            self.session = None


# Global instance
xtrading_integration = XTradingIntegration()