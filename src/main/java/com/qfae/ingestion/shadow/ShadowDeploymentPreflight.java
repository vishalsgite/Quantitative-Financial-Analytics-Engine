package com.qfae.ingestion.shadow;

import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

@Configuration(proxyBeanMethods = false)
class ShadowDeploymentPreflight {

    @Bean
    static BeanFactoryPostProcessor shadowDeploymentPolicy(Environment environment) {
        return beanFactory -> validate(environment);
    }

    static void validate(Environment environment) {
        var policy = environment.getProperty("qfae.shadow.deployment-policy",
                ScopedLiveUniverse.DeploymentPolicy.class, ScopedLiveUniverse.DeploymentPolicy.GENERIC);
        if (policy == ScopedLiveUniverse.DeploymentPolicy.SINGLE_UNDERLYING
                && (!environment.getProperty("qfae.shadow.enabled", Boolean.class, false)
                    || !environment.getProperty("qfae.shadow.restricted-live", Boolean.class, false)
                    || environment.getProperty("qfae.runtime.legacy-enabled", Boolean.class, true)
                    || environment.getProperty("qfae.trigger.enabled", Boolean.class, false))) {
            throw new IllegalArgumentException("SINGLE_UNDERLYING requires restricted shadow and legacy processing disabled");
        }
    }
}
