"""
Complete XTrading API Router - Fixed Version
Uses regular Python classes instead of dataclasses to avoid import issues
"""

from typing import Dict, List, Optional, Any
from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel

from services.accounts_service import AccountsService
from deps import get_accounts_service
import asyncio
import time

# Smart contract imports
try:
    from web3 import Web3
    from web3.exceptions import TransactionNotFound
    from eth_account import Account
    from eth_utils import to_checksum_address, to_wei
    from eth_abi import encode
    SMART_CONTRACTS_AVAILABLE = True
except ImportError:
    SMART_CONTRACTS_AVAILABLE = False

router = APIRouter(tags=["XTrading Complete"], prefix="/xtrading-complete")

# Import XTrading integration
from services.xtrading_integration import xtrading_integration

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

class TransactionResult:
    """Regular Python class instead of dataclass"""
    def __init__(self, success: bool, tx_hash: str = None, block_number: int = None, gas_used: int = None, error: str = None):
        self.success = success
        self.tx_hash = tx_hash
        self.block_number = block_number
        self.gas_used = gas_used
        self.error = error

class OrderRequest(BaseModel):
    account_name: str
    connector_name: str
    side: str  # "BUY" or "SELL"
    amount: float
    price: Optional[float] = None

class MarketOrderRequest(BaseModel):
    account_name: str
    connector_name: str
    side: str  # "BUY" or "SELL"
    amount: float

async def place_smart_contract_limit_order(private_key: str, side: str, amount: float, price: float) -> Dict[str, Any]:
    """Direct smart contract limit order placement"""
    try:
        if not SMART_CONTRACTS_AVAILABLE:
            return {"error": "Smart contract dependencies not available"}

        print(f"🔗 Smart contract order: {side} {amount} BTC @ ${price}")

        # Connect to Web3
        w3 = Web3(Web3.HTTPProvider(RPC_URL))
        if not w3.is_connected():
            return {"error": "Failed to connect to blockchain"}

        # Setup account (DO NOT LOG PRIVATE KEY)
        if not private_key.startswith('0x'):
            private_key = '0x' + private_key
        account = Account.from_key(private_key)
        wallet_address = account.address
        print(f"📋 Using wallet: {wallet_address}")

        # Setup contract
        contract = w3.eth.contract(
            address=to_checksum_address(ORDER_BOOK_ADDRESS),
            abi=ORDER_BOOK_ABI
        )

        # Convert amounts
        amount_satoshis = int(float(amount) * 1e8)
        price_micro_usdc = int(float(price) * 1e6)
        is_buy = side.upper() == "BUY"

        print(f"📋 Order: {amount_satoshis} satoshis @ {price_micro_usdc} micro-USDC, is_buy={is_buy}")

        # Encode order data
        order_data = encode(
            ['address', 'uint256', 'uint256', 'bool'],
            [to_checksum_address(wallet_address), amount_satoshis, price_micro_usdc, is_buy]
        )

        print(f"📋 Encoded data: {order_data.hex()[:20]}...")

        # Build transaction
        gas_price = int(w3.eth.gas_price * 1.1)  # 10% buffer
        nonce = w3.eth.get_transaction_count(wallet_address)

        tx = contract.functions.addMakerOrder(order_data).build_transaction({
            'from': wallet_address,
            'gas': 300000,
            'gasPrice': gas_price,
            'nonce': nonce,
            'chainId': CHAIN_ID,
        })

        # Sign and send transaction
        signed_tx = account.sign_transaction(tx)
        # Fix for different web3 versions - use .raw_transaction if rawTransaction doesn't exist
        raw_tx = getattr(signed_tx, 'rawTransaction', getattr(signed_tx, 'raw_transaction', None))
        if raw_tx is None:
            return {"error": "Failed to get raw transaction data"}
        tx_hash = w3.eth.send_raw_transaction(raw_tx).hex()

        print(f"🔗 Transaction sent: {tx_hash}")

        # Wait for confirmation (simplified)
        start_time = time.time()
        while time.time() - start_time < 60:  # 60 second timeout
            try:
                receipt = w3.eth.get_transaction_receipt(tx_hash)
                if receipt.status == 1:
                    print(f"✅ Transaction confirmed in block {receipt.blockNumber}")
                    return {
                        "success": True,
                        "order_id": tx_hash,
                        "message": f"Smart contract limit order placed: {side.upper()} {amount} BTC @ ${price}",
                        "tx_hash": tx_hash,
                        "block_number": receipt.blockNumber,
                        "gas_used": receipt.gasUsed,
                        "price": str(price),
                        "amount": str(amount),
                        "side": side.upper()
                    }
                else:
                    return {"error": "Transaction failed on-chain"}
            except TransactionNotFound:
                await asyncio.sleep(3)
                continue

        return {"error": "Transaction timeout"}

    except Exception as e:
        print(f"❌ Smart contract error: {e}")
        return {"error": f"Smart contract error: {str(e)}"}





@router.post("/orders/limit")
async def place_limit_order(
    order: OrderRequest,
    accounts_service: AccountsService = Depends(get_accounts_service)
) -> Dict[str, Any]:
    """Place limit order using smart contracts with selected account credentials"""
    try:
        if not order.price:
            raise HTTPException(status_code=400, detail="Price required for limit orders")
        
        # Get connector instance for the selected account
        connector = await accounts_service.get_connector_instance(
            account_name=order.account_name,
            connector_name=order.connector_name
        )

        # Extract private key from connector
        if not hasattr(connector, '_wallet_private_key'):
            raise HTTPException(status_code=400, detail="No private key found for selected account")

        private_key = connector._wallet_private_key

        # Initialize XTrading integration with private key (this will derive wallet address)
        xtrading_integration.init_account_from_private_key(private_key)
        if hasattr(connector, '_wallet_address') and connector._wallet_address:
            xtrading_integration.wallet_address = connector._wallet_address

        # Place order using smart contract method
        result = await xtrading_integration.place_limit_order_smart_contract(
            side=order.side,
            amount=order.amount,
            price=order.price
        )
        
        if "error" in result:
            raise HTTPException(status_code=400, detail=result["error"])
        
        return result
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/orders/market")
async def place_market_order(
    order: MarketOrderRequest,
    accounts_service: AccountsService = Depends(get_accounts_service)
) -> Dict[str, Any]:
    """Place market order using smart contracts with selected account credentials"""
    try:
        # Get connector instance for the selected account
        connector = await accounts_service.get_connector_instance(
            account_name=order.account_name,
            connector_name=order.connector_name
        )

        # Extract private key from connector
        if not hasattr(connector, '_wallet_private_key'):
            raise HTTPException(status_code=400, detail="No private key found for selected account")

        private_key = connector._wallet_private_key

        # Initialize XTrading integration with private key (this will derive wallet address)
        xtrading_integration.init_account_from_private_key(private_key)
        if hasattr(connector, '_wallet_address') and connector._wallet_address:
            xtrading_integration.wallet_address = connector._wallet_address

        # Place market order using API method with Bearer token
        result = await xtrading_integration.place_market_order(
            side=order.side,
            amount=order.amount
        )
        
        if "error" in result:
            raise HTTPException(status_code=400, detail=result["error"])
        
        return result
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/orderbook")
async def get_orderbook(tick_size: str = "0.001"):
    """Get XTrading order book"""
    try:
        orderbook = await xtrading_integration.get_order_book(tick_size)
        if orderbook:
            return orderbook
        else:
            raise HTTPException(status_code=404, detail="Failed to get orderbook")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error getting orderbook: {str(e)}")

@router.get("/funding")
async def get_funding():
    """Get XTrading funding rate"""
    try:
        funding = await xtrading_integration.get_funding_rate()
        if funding:
            return funding
        else:
            raise HTTPException(status_code=404, detail="Failed to get funding rate")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error getting funding rate: {str(e)}")

@router.get("/balances")
async def get_balances(
    account_name: str,
    connector_name: str,
    accounts_service: AccountsService = Depends(get_accounts_service)
):
    """Get XTrading account balances"""
    try:
        # Get connector instance for the selected account
        connector = await accounts_service.get_connector_instance(
            account_name=account_name,
            connector_name=connector_name
        )
        if not hasattr(connector, '_wallet_private_key'):
            raise HTTPException(status_code=400, detail="No private key found for selected account")
        private_key = connector._wallet_private_key
        xtrading_integration.init_account_from_private_key(private_key)
        if hasattr(connector, '_wallet_address') and connector._wallet_address:
            xtrading_integration.wallet_address = connector._wallet_address

        balances = await xtrading_integration.get_account_balances()
        if balances:
            return balances
        else:
            raise HTTPException(status_code=404, detail="Failed to get balances")
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error getting balances: {str(e)}")

@router.get("/positions")
async def get_positions(
    account_name: str,
    connector_name: str,
    accounts_service: AccountsService = Depends(get_accounts_service)
):
    """Get XTrading positions"""
    try:
        connector = await accounts_service.get_connector_instance(
            account_name=account_name,
            connector_name=connector_name
        )
        if not hasattr(connector, '_wallet_private_key'):
            raise HTTPException(status_code=400, detail="No private key found for selected account")
        private_key = connector._wallet_private_key
        xtrading_integration.init_account_from_private_key(private_key)
        if hasattr(connector, '_wallet_address') and connector._wallet_address:
            xtrading_integration.wallet_address = connector._wallet_address

        positions = await xtrading_integration.get_positions()
        return positions
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error getting positions: {str(e)}")

@router.get("/orders")
async def get_orders(
    account_name: str,
    connector_name: str,
    accounts_service: AccountsService = Depends(get_accounts_service)
):
    """Get XTrading active orders"""
    try:
        connector = await accounts_service.get_connector_instance(
            account_name=account_name,
            connector_name=connector_name
        )
        if not hasattr(connector, '_wallet_private_key'):
            raise HTTPException(status_code=400, detail="No private key found for selected account")
        private_key = connector._wallet_private_key
        xtrading_integration.init_account_from_private_key(private_key)
        if hasattr(connector, '_wallet_address') and connector._wallet_address:
            xtrading_integration.wallet_address = connector._wallet_address

        orders = await xtrading_integration.get_orders()
        return orders
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error getting orders: {str(e)}")

@router.get("/orders/history")
async def get_order_history(
    account_name: str,
    connector_name: str,
    accounts_service: AccountsService = Depends(get_accounts_service)
):
    """Get XTrading order history"""
    try:
        connector = await accounts_service.get_connector_instance(
            account_name=account_name,
            connector_name=connector_name
        )
        if not hasattr(connector, '_wallet_private_key'):
            raise HTTPException(status_code=400, detail="No private key found for selected account")
        private_key = connector._wallet_private_key
        xtrading_integration.init_account_from_private_key(private_key)
        if hasattr(connector, '_wallet_address') and connector._wallet_address:
            xtrading_integration.wallet_address = connector._wallet_address

        history = await xtrading_integration.get_order_history()
        return history
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error getting order history: {str(e)}")

@router.get("/wallet/info")
async def get_wallet_info(
    account_name: str,
    connector_name: str,
    accounts_service: AccountsService = Depends(get_accounts_service)
):
    """Get XTrading wallet information"""
    try:
        connector = await accounts_service.get_connector_instance(
            account_name=account_name,
            connector_name=connector_name
        )
        if not hasattr(connector, '_wallet_private_key'):
            raise HTTPException(status_code=400, detail="No private key found for selected account")
        xtrading_integration.init_account_from_private_key(connector._wallet_private_key)

        wallet_info = await xtrading_integration.get_wallet_info()
        return wallet_info
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error getting wallet info: {str(e)}")

@router.get("/health")
async def health_check():
    """Simple health check endpoint"""
    return {"status": "ok", "smart_contracts_available": SMART_CONTRACTS_AVAILABLE}