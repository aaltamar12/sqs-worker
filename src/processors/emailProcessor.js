const processOrderEmail = async ({ customer, orderId, total }) => {
  console.log(`Sending order email to ${customer.email} for order #${orderId} ($${total})`);
  // SendGrid/SES integration here
};

module.exports = { processOrderEmail };
