"""
Lightweight Smart Contract Interface for XTrading Limit Orders
Extracted only the essential functions needed for limit order placement
"""

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Optional

# Only import if available
try:
    from web3 import Web3
    from web3.contract import Contract
    from web3.exceptions import TransactionNotFound
    from eth_account import Account
    from eth_account.signers.local import LocalAccount
    from eth_utils import to_checksum_address, to_wei, from_wei
    from eth_abi import encode
    WEB3_AVAILABLE = True
except ImportError:
    WEB3_AVAILABLE = False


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


class XTradingSmartContracts:
    """
    Lightweight XTrading Smart Contract Interface
    Contains only the essential functionality for limit order placement
    """
    
    # Contract addresses on Base Sepolia
    USDC_TOKEN = "0xd7b0cba7b33A1890b23BFDFb0b7BF96c3e0B9B63"
    ORDER_BOOK = "0x415276dB5faaBB9518B48c7424C5Ec1D62125667"
    
    # Base Sepolia chain configuration
    CHAIN_ID = 84532
    RPC_URL = "https://sepolia.base.org"
    
    # Minimal OrderBook ABI - only what we need
    ORDER_BOOK_ABI = [
        {
            "inputs": [
                {
                    "internalType": "bytes",
                    "name": "_orderData",
                    "type": "bytes"
                }
            ],
            "name": "addMakerOrder",
            "outputs": [
                {
                    "internalType": "uint256",
                    "name": "",
                    "type": "uint256"
                }
            ],
            "stateMutability": "nonpayable",
            "type": "function"
        }
    ]
    
    def __init__(self, private_key: str):
        """Initialize with private key"""
        if not WEB3_AVAILABLE:
            raise ImportError("Web3 dependencies not available")
            
        self.logger = logging.getLogger(__name__)
        
        # Initialize Web3
        self.w3 = Web3(Web3.HTTPProvider(self.RPC_URL))
        if not self.w3.is_connected():
            raise ConnectionError(f"Failed to connect to {self.RPC_URL}")
        
        # Setup account
        if not private_key.startswith('0x'):
            private_key = '0x' + private_key
        
        self.account: LocalAccount = Account.from_key(private_key)
        self.address = self.account.address
        
        # Initialize OrderBook contract
        self.order_book_contract = self.w3.eth.contract(
            address=to_checksum_address(self.ORDER_BOOK),
            abi=self.ORDER_BOOK_ABI
        )
        
        self.logger.info(f"✅ Smart contracts initialized for {self.address}")
    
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
        return self.w3.eth.get_transaction_count(self.address)
    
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
    
    async def place_limit_order(self, order_params: OrderParams) -> TransactionResult:
        """
        Place a limit order on XTrading OrderBook
        This is the core function extracted from trader_interface/xtrading_contracts.py
        """
        try:
            # Convert amounts to contract units
            amount_satoshis = self.btc_to_satoshis(order_params.amount_btc)
            price_micro_usdc = self.usd_to_micro_usdc(order_params.price_usd)
            
            side_str = "BUY" if order_params.is_buy else "SELL"
            self.logger.info(
                f"📋 Placing {side_str} order: {order_params.amount_btc} BTC at ${order_params.price_usd}"
            )
            
            # Encode order parameters
            order_data = self.encode_order_params(
                self.address,
                amount_satoshis,
                price_micro_usdc,
                order_params.is_buy
            )
            
            # Build transaction
            tx = self.order_book_contract.functions.addMakerOrder(
                order_data
            ).build_transaction({
                'from': self.address,
                'gas': 300000,  # Estimated gas for order placement
                'gasPrice': self.get_current_gas_price(),
                'nonce': self.get_nonce(),
                'chainId': self.CHAIN_ID,
            })
            
            # Sign and send
            signed_tx = self.account.sign_transaction(tx)
            tx_hash = self.w3.eth.send_raw_transaction(signed_tx.rawTransaction).hex()
            
            self.logger.info(f"📊 Order transaction sent: {tx_hash}")
            
            # Wait for confirmation
            result = await self.wait_for_transaction(tx_hash)
            if result.success:
                self.logger.info(f"✅ {side_str} order placed successfully!")
            else:
                self.logger.error(f"❌ {side_str} order failed: {result.error}")
            
            return result
            
        except Exception as e:
            self.logger.error(f"❌ Failed to place limit order: {e}")
            return TransactionResult(success=False, error=str(e))