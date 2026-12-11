package com.industrialoperations.platform.realtime;

import org.springframework.messaging.MessagingException;
import org.springframework.messaging.Message;

public class ClientFrameRejectedException extends MessagingException {

    public ClientFrameRejectedException(Message<?> message) {
        super(message, "Client frame not permitted.");
    }

}
