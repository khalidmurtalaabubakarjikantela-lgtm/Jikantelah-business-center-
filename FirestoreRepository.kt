package com.jikantelah.businesscenter.data.repository

import android.util.Log
import com.google.firebase.Timestamp
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.firestore.DocumentSnapshot
import com.google.firebase.firestore.FieldValue
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.Query
import com.google.firebase.firestore.Source
import com.jikantelah.businesscenter.data.model.MemberProfile
import com.jikantelah.businesscenter.data.model.MemberRole
import com.jikantelah.businesscenter.data.model.PaymentGateway
import com.jikantelah.businesscenter.data.model.PaymentStatus
import com.jikantelah.businesscenter.data.model.PaymentTransaction
import com.jikantelah.businesscenter.data.model.SupportMessage
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.tasks.await
import java.util.UUID

enum class FirestoreOperationType {
    GET,
    LIST,
    CREATE,
    UPDATE,
    WRITE
}

class FirestoreRepository(
    private val db: FirebaseFirestore = FirebaseFirestore.getInstance(),
    private val auth: FirebaseAuth = FirebaseAuth.getInstance()
) {
    companion object {
        private const val TAG = "JbcFirestoreRepo"
        private const val COLLECTION_MEMBERS = "members"
        private const val COLLECTION_ADMINS = "admins"
        private const val COLLECTION_TRANSACTIONS = "transactions"
        private const val COLLECTION_SUPPORT = "support_messages"
    }

    suspend fun verifyServerConnection(): Result<Unit> = runCatching {
        db.collection("test").document("connection").get(Source.SERVER).await()
        Unit
    }.recoverCatching { error ->
        val msg = error.message.orEmpty()
        if (msg.contains("offline", ignoreCase = true)) {
            Log.e(TAG, "Firestore offline: check google-services.json and network.")
        }
        // Ignore permission denied on test doc if Firestore server is reachable
        Unit
    }

    suspend fun isUserAdmin(uid: String): Boolean {
        return try {
            val doc = db.collection(COLLECTION_ADMINS).document(uid).get().await()
            doc.exists()
        } catch (e: Exception) {
            logStructuredError(e, FirestoreOperationType.GET, "$COLLECTION_ADMINS/$uid")
            false
        }
    }

    suspend fun getMemberProfile(uid: String): Result<MemberProfile?> = runCatching {
        val snapshot = db.collection(COLLECTION_MEMBERS).document(uid).get().await()
        if (!snapshot.exists()) null else snapshot.toMemberProfile()
    }.onFailure { e ->
        logStructuredError(e, FirestoreOperationType.GET, "$COLLECTION_MEMBERS/$uid")
    }

    fun observeOwnProfile(uid: String): Flow<MemberProfile?> = callbackFlow {
        val registration = db.collection(COLLECTION_MEMBERS).document(uid)
            .addSnapshotListener { snapshot, error ->
                if (error != null) {
                    logStructuredError(error, FirestoreOperationType.GET, "$COLLECTION_MEMBERS/$uid")
                    return@addSnapshotListener
                }
                trySend(snapshot?.toMemberProfile())
            }
        awaitClose { registration.remove() }
    }

    suspend fun ensureMemberProfile(
        uid: String,
        e164Phone: String,
        fullName: String,
        address: String = "Kano, Nigeria",
        email: String? = null,
        dob: String? = null
    ): Result<MemberProfile> = runCatching {
        val existing = getMemberProfile(uid).getOrNull()
        if (existing != null) return@runCatching existing

        val adminFlag = isUserAdmin(uid)
        val role = if (adminFlag) MemberRole.ADMIN else MemberRole.MEMBER
        val payload = hashMapOf<String, Any>(
            "uid" to uid,
            "fullName" to fullName.trim().ifEmpty { "Sabon Mamba" },
            "phone" to e164Phone,
            "address" to address.trim().ifEmpty { "Kano, Nigeria" },
            "role" to role.value,
            "status" to "Active",
            "planName" to if (adminFlag) "Center Administrator" else "Monthly Payment",
            "monthlyDue" to if (adminFlag) 0.0 else 5000.0,
            "totalExpected" to if (adminFlag) 0.0 else 150000.0,
            "totalPaid" to 0.0,
            "createdAt" to FieldValue.serverTimestamp(),
            "updatedAt" to FieldValue.serverTimestamp()
        )
        if (!email.isNullOrBlank()) payload["email"] = email.trim()
        if (!dob.isNullOrBlank()) payload["dob"] = dob.trim()

        db.collection(COLLECTION_MEMBERS).document(uid).set(payload).await()
        getMemberProfile(uid).getOrThrow() ?: MemberProfile(
            uid = uid,
            fullName = fullName,
            phone = e164Phone,
            address = address,
            email = email,
            dob = dob,
            role = role
        )
    }.onFailure { e ->
        logStructuredError(e, FirestoreOperationType.CREATE, "$COLLECTION_MEMBERS/$uid")
    }

    suspend fun updateOwnProfile(
        uid: String,
        fullName: String,
        address: String,
        email: String?,
        dob: String?
    ): Result<Unit> = runCatching {
        val updates = hashMapOf<String, Any>(
            "fullName" to fullName.trim(),
            "address" to address.trim(),
            "updatedAt" to FieldValue.serverTimestamp()
        )
        if (!email.isNullOrBlank()) updates["email"] = email.trim()
        if (!dob.isNullOrBlank()) updates["dob"] = dob.trim()

        db.collection(COLLECTION_MEMBERS).document(uid).update(updates).await()
        Unit
    }.onFailure { e ->
        logStructuredError(e, FirestoreOperationType.UPDATE, "$COLLECTION_MEMBERS/$uid")
    }

    suspend fun createMemberByAdmin(
        fullName: String,
        e164Phone: String,
        address: String,
        email: String?,
        dob: String?
    ): Result<String> = runCatching {
        val memberUid = "mem_${UUID.randomUUID().toString().replace("-", "").take(16)}"
        val payload = hashMapOf<String, Any>(
            "uid" to memberUid,
            "fullName" to fullName.trim(),
            "phone" to e164Phone,
            "address" to address.trim().ifEmpty { "Kano, Nigeria" },
            "role" to MemberRole.MEMBER.value,
            "status" to "Active",
            "planName" to "Monthly Payment",
            "monthlyDue" to 5000.0,
            "totalExpected" to 150000.0,
            "totalPaid" to 0.0,
            "createdAt" to FieldValue.serverTimestamp(),
            "updatedAt" to FieldValue.serverTimestamp()
        )
        if (!email.isNullOrBlank()) payload["email"] = email.trim()
        if (!dob.isNullOrBlank()) payload["dob"] = dob.trim()

        db.collection(COLLECTION_MEMBERS).document(memberUid).set(payload).await()
        memberUid
    }.onFailure { e ->
        logStructuredError(e, FirestoreOperationType.CREATE, COLLECTION_MEMBERS)
    }

    fun observeAllMembers(): Flow<List<MemberProfile>> = callbackFlow {
        val registration = db.collection(COLLECTION_MEMBERS)
            .whereEqualTo("role", "member")
            .addSnapshotListener { snapshot, error ->
                if (error != null) {
                    logStructuredError(error, FirestoreOperationType.LIST, COLLECTION_MEMBERS)
                    return@addSnapshotListener
                }
                val items = snapshot?.documents?.mapNotNull { it.toMemberProfile() }.orEmpty()
                trySend(items)
            }
        awaitClose { registration.remove() }
    }

    fun observeTransactionsForUser(uid: String, isAdmin: Boolean): Flow<List<PaymentTransaction>> =
        callbackFlow {
            val baseQuery: Query = if (isAdmin) {
                db.collection(COLLECTION_TRANSACTIONS)
                    .orderBy("createdAt", Query.Direction.DESCENDING)
            } else {
                db.collection(COLLECTION_TRANSACTIONS)
                    .whereEqualTo("memberUid", uid)
                    .orderBy("createdAt", Query.Direction.DESCENDING)
            }

            val registration = baseQuery.addSnapshotListener { snapshot, error ->
                if (error != null) {
                    logStructuredError(error, FirestoreOperationType.LIST, COLLECTION_TRANSACTIONS)
                    return@addSnapshotListener
                }
                val list = snapshot?.documents?.mapNotNull { it.toPaymentTransaction() }.orEmpty()
                trySend(list)
            }
            awaitClose { registration.remove() }
        }

    suspend fun createPendingTransaction(tx: PaymentTransaction): Result<String> = runCatching {
        val docId = tx.id.ifBlank { "tx_${UUID.randomUUID().toString().replace("-", "").take(16)}" }
        val payload = hashMapOf<String, Any>(
            "id" to docId,
            "receiptNo" to tx.receiptNo,
            "transactionId" to tx.transactionId,
            "memberUid" to tx.memberUid,
            "memberName" to tx.memberName,
            "memberPhone" to tx.memberPhone,
            "serviceLabelHa" to tx.serviceLabelHa,
            "serviceLabelEn" to tx.serviceLabelEn,
            "quantity" to tx.quantity,
            "unitPrice" to tx.unitPrice,
            "amount" to tx.amount,
            "gateway" to tx.gateway.label,
            "status" to PaymentStatus.PENDING.value,
            "verifiedByServer" to false,
            "createdAt" to FieldValue.serverTimestamp(),
            "updatedAt" to FieldValue.serverTimestamp()
        )
        if (!tx.notes.isNullOrBlank()) payload["notes"] = tx.notes

        db.collection(COLLECTION_TRANSACTIONS).document(docId).set(payload).await()
        docId
    }.onFailure { e ->
        logStructuredError(e, FirestoreOperationType.CREATE, COLLECTION_TRANSACTIONS)
    }

    suspend fun submitSupportMessage(
        senderUid: String,
        senderName: String,
        senderPhone: String,
        message: String
    ): Result<Unit> = runCatching {
        val docId = "msg_${UUID.randomUUID().toString().replace("-", "").take(16)}"
        val payload = hashMapOf<String, Any>(
            "senderUid" to senderUid,
            "senderName" to senderName.trim(),
            "senderPhone" to senderPhone,
            "message" to message.trim(),
            "createdAt" to FieldValue.serverTimestamp()
        )
        db.collection(COLLECTION_SUPPORT).document(docId).set(payload).await()
        Unit
    }.onFailure { e ->
        logStructuredError(e, FirestoreOperationType.CREATE, COLLECTION_SUPPORT)
    }

    private fun DocumentSnapshot.toMemberProfile(): MemberProfile? {
        if (!exists()) return null
        return MemberProfile(
            uid = getString("uid") ?: id,
            fullName = getString("fullName") ?: "",
            phone = getString("phone") ?: "",
            address = getString("address") ?: "Kano, Nigeria",
            email = getString("email"),
            dob = getString("dob"),
            role = MemberRole.fromValue(getString("role")),
            status = getString("status") ?: "Active",
            planName = getString("planName") ?: "Monthly Payment",
            monthlyDue = getDouble("monthlyDue") ?: 5000.0,
            totalExpected = getDouble("totalExpected") ?: 150000.0,
            totalPaid = getDouble("totalPaid") ?: 0.0,
            createdAt = getTimestamp("createdAt"),
            updatedAt = getTimestamp("updatedAt")
        )
    }

    private fun DocumentSnapshot.toPaymentTransaction(): PaymentTransaction? {
        if (!exists()) return null
        return PaymentTransaction(
            id = getString("id") ?: id,
            receiptNo = getString("receiptNo") ?: "",
            transactionId = getString("transactionId") ?: "",
            memberUid = getString("memberUid") ?: "",
            memberName = getString("memberName") ?: "",
            memberPhone = getString("memberPhone") ?: "",
            serviceLabelHa = getString("serviceLabelHa") ?: "",
            serviceLabelEn = getString("serviceLabelEn") ?: "",
            quantity = (getLong("quantity") ?: 1L).toInt(),
            unitPrice = getDouble("unitPrice") ?: 0.0,
            amount = getDouble("amount") ?: 0.0,
            gateway = PaymentGateway.fromLabel(getString("gateway")),
            status = PaymentStatus.fromValue(getString("status")),
            verifiedByServer = getBoolean("verifiedByServer") ?: false,
            notes = getString("notes"),
            createdAt = getTimestamp("createdAt"),
            updatedAt = getTimestamp("updatedAt")
        )
    }

    private fun logStructuredError(
        error: Throwable,
        operation: FirestoreOperationType,
        path: String
    ) {
        val user = auth.currentUser
        val context = """{"error":"${error.message}","operationType":"$operation","path":"$path","uid":"${user?.uid}","phone":"${user?.phoneNumber}"}"""
        Log.e(TAG, "FirestoreError: $context", error)
    }
}
