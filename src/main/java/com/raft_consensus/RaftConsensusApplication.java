package com.raft_consensus;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;


@SpringBootApplication
@EnableScheduling
public class RaftConsensusApplication {

    public static void main(String[] args) {
        SpringApplication.run(RaftConsensusApplication.class, args);
    }

}
