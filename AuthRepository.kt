package com.jikantelah.businesscenter.data.repository

import android.app.Activity
import com.google.firebase.FirebaseException
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.auth.FirebaseUser
import com.google.firebase.auth.PhoneAuthCredential
import com.google.firebase.auth.PhoneAuthOptions
import com.google.firebase.auth.PhoneAuthProvider
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.tasks.await
import java.util.concurrent.TimeUnit

sealed class OtpSendEvent {
    data class CodeSent(
        val verificationId: String,
        val resendToken: PhoneAuthProvider.ForceResendingToken
    ) : OtpSendEvent()

    data class AutoVerified(val credential: PhoneAuthCredential) : OtpSendEvent()
    data class Failed(val message: String) : OtpSendEvent()
}

class AuthRepository(
    private val auth: FirebaseAuth = FirebaseAuth.getInstance()
) {
    val currentUser: FirebaseUser?
        get() = auth.currentUser

    fun observeAuthState(): Flow<FirebaseUser?> = callbackFlow {
        val listener = FirebaseAuth.AuthStateListener { firebaseAuth ->
            trySend(firebaseAuth.currentUser)
        }
        auth.addAuthStateListener(listener)
        awaitClose { auth.removeAuthStateListener(listener) }
    }

    fun sendPhoneOtp(
        e164Phone: String,
        activity: Activity,
        resendToken: PhoneAuthProvider.ForceResendingToken? = null,
        onEvent: (OtpSendEvent) -> Unit
    ) {
        val callbacks = object : PhoneAuthProvider.OnVerificationStateChangedCallbacks() {
            override fun onVerificationCompleted(credential: PhoneAuthCredential) {
                onEvent(OtpSendEvent.AutoVerified(credential))
            }

            override fun onVerificationFailed(e: FirebaseException) {
                onEvent(
                    OtpSendEvent.Failed(
                        e.localizedMessage ?: "An kasa aika OTP. Tabbatar da lambar wayar da intanet."
                    )
                )
            }

            override fun onCodeSent(
                verificationId: String,
                token: PhoneAuthProvider.ForceResendingToken
            ) {
                onEvent(OtpSendEvent.CodeSent(verificationId, token))
            }
        }

        val builder = PhoneAuthOptions.newBuilder(auth)
            .setPhoneNumber(e164Phone)
            .setTimeout(60L, TimeUnit.SECONDS)
            .setActivity(activity)
            .setCallbacks(callbacks)

        if (resendToken != null) {
            builder.setForceResendingToken(resendToken)
        }

        PhoneAuthProvider.verifyPhoneNumber(builder.build())
    }

    suspend fun signInWithOtpCode(verificationId: String, code: String): Result<FirebaseUser> =
        runCatching {
            val credential = PhoneAuthProvider.getCredential(verificationId, code)
            signInWithCredential(credential).getOrThrow()
        }

    suspend fun signInWithCredential(credential: PhoneAuthCredential): Result<FirebaseUser> =
        runCatching {
            val result = auth.signInWithCredential(credential).await()
            result.user ?: error("Ba a sami bayanin mai amfani ba bayan shiga.")
        }

    fun signOut() {
        auth.signOut()
    }
}

tailrec fun android.content.Context.findActivity(): Activity? = when (this) {
    is Activity -> this
    is android.content.ContextWrapper -> baseContext.findActivity()
    else -> null
}
